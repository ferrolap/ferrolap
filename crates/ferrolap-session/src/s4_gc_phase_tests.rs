//! GC 三个删除阶段之间的注入点（测试计划 §2.7 / M4-01）。
//!
//! 在过期 Snapshot 删除之后、以及非 Live Manifest 删除之后分别中断并重跑；
//! 表在 TRUNCATE 之后再次 INSERT，使 Live Manifest 与数据文件非空且受保护。

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{CatalogStore, MemMetaStore, ReadOptions, table_head_key};
use ferrolap_common::{Config, Error, Result, TableId};
use ferrolap_storage_api::{
    DurableLocalFileSystem, MemCommitter, MemEngine, decode_manifest, decode_snapshot,
    decode_table_head, local_s4_directory_sweep_supported, prefix_from_snapshot_path,
};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;

use crate::{Engine, EngineStorage};

const RETENTION: Duration = Duration::from_secs(60);
const GRACE: Duration = Duration::from_secs(10);
const MARGIN: Duration = Duration::from_secs(2);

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
        "ferrolap-s4-gc-phase-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    TempRoot(path)
}

fn engine_with_local() -> (TempRoot, Engine, Arc<DurableLocalFileSystem>) {
    let tmp = temp_root("sess");
    let store = Arc::new(DurableLocalFileSystem::open(&tmp.0).unwrap());
    let objects: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let metadata = Arc::new(MemMetaStore::new());
    let memory_metadata = metadata.clone();
    let memory_objects = objects.clone();
    let engine = Engine::open_with_storage(&Config::default(), metadata, objects, move |_| {
        Ok(EngineStorage {
            format: Arc::new(MemEngine::column(
                memory_objects.clone(),
                memory_metadata.clone(),
            )),
            committer: Arc::new(MemCommitter::new(memory_metadata, memory_objects)),
            parquet_scan: None,
        })
    })
    .unwrap();
    (tmp, engine, store)
}

fn future_now() -> SystemTime {
    SystemTime::now() + RETENTION + GRACE + MARGIN + Duration::from_secs(5)
}

#[derive(Clone, Copy)]
enum InterruptAt {
    AfterExpiredSnapshots,
    AfterStaleManifests,
}

struct PhaseState {
    store: Option<Arc<DurableLocalFileSystem>>,
    interrupt: Option<InterruptAt>,
    after_expired: Vec<String>,
    after_manifests: Vec<String>,
}

fn phase_state() -> &'static Mutex<PhaseState> {
    static STATE: OnceLock<Mutex<PhaseState>> = OnceLock::new();
    STATE.get_or_init(|| {
        Mutex::new(PhaseState {
            store: None,
            interrupt: None,
            after_expired: Vec::new(),
            after_manifests: Vec::new(),
        })
    })
}

fn listed_objects(store: &DurableLocalFileSystem) -> Vec<String> {
    let mut names = Vec::new();
    fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else if let Ok(rel) = path.strip_prefix(root) {
                out.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    walk(store.root(), store.root(), &mut names);
    names.sort();
    names
}

fn record_listed(slot: u8) -> Result<()> {
    let mut guard = phase_state().lock().unwrap();
    let store = guard.store.clone().expect("phase store");
    let names = listed_objects(&store);
    if slot == 1 {
        guard.after_expired = names;
    } else {
        guard.after_manifests = names;
    }
    Ok(())
}

fn after_snapshots() -> Result<()> {
    record_listed(1)?;
    let interrupt = phase_state()
        .lock()
        .unwrap()
        .interrupt
        .is_some_and(|item| matches!(item, InterruptAt::AfterExpiredSnapshots));
    if interrupt {
        Err(Error::internal(
            "test interrupt after expired snapshot deletes",
        ))
    } else {
        Ok(())
    }
}

fn after_manifests() -> Result<()> {
    record_listed(2)?;
    let interrupt = phase_state()
        .lock()
        .unwrap()
        .interrupt
        .is_some_and(|item| matches!(item, InterruptAt::AfterStaleManifests));
    if interrupt {
        Err(Error::internal(
            "test interrupt after stale manifest deletes",
        ))
    } else {
        Ok(())
    }
}

fn count_kind(paths: &[String], needle: &str) -> usize {
    paths.iter().filter(|path| path.contains(needle)).count()
}

fn is_data(path: &str) -> bool {
    path.contains("/data/") || path.ends_with(".arrow") || path.ends_with(".parquet")
}

fn assert_live_present(paths: &[String], live: &[String], when: &str) {
    for path in live {
        assert!(
            paths.iter().any(|item| item == path),
            "{when}: Live 对象必须仍在: {path}, listed={paths:?}"
        );
    }
}

async fn live_paths(store: &dyn ObjectStore, snapshot_path: &str) -> Vec<String> {
    let mut live = vec![snapshot_path.to_owned()];
    let bytes = store
        .get(&ObjectPath::from(snapshot_path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = decode_snapshot(snapshot_path, &bytes).unwrap();
    for manifest in &snapshot.manifests {
        live.push(manifest.path.clone());
        let bytes = store
            .get(&ObjectPath::from(manifest.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = decode_manifest(&manifest.path, &bytes).unwrap();
        for file in decoded.files {
            live.push(file.path);
        }
    }
    live.sort();
    live.dedup();
    live
}

async fn prepare_table(engine: &Engine, store: &DurableLocalFileSystem) -> (TableId, Vec<String>) {
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    session
        .execute_sql("INSERT INTO T VALUES (1)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO T VALUES (2)")
        .await
        .unwrap();
    session.execute_sql("TRUNCATE TABLE T").await.unwrap();
    session
        .execute_sql("INSERT INTO T VALUES (3)")
        .await
        .unwrap();
    drop(session);

    let dbs = engine.catalog.list_databases().await.unwrap();
    let db = dbs
        .into_iter()
        .find(|db| db.name == "Db")
        .expect("database Db");
    let tables = engine.catalog.list_tables(db.id).await.unwrap();
    let table = tables.into_iter().next().expect("table");
    let raw = engine
        .metadata
        .get(table_head_key(table.id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    let head = decode_table_head(&raw).unwrap();
    let live = live_paths(store, &head.snapshot_path).await;
    assert!(
        live.iter().any(|path| path.contains("/manifest/")),
        "Live Manifest 必须非空: {live:?}"
    );
    assert!(
        live.iter().any(|path| is_data(path)),
        "Live 数据文件必须非空: {live:?}"
    );
    (table.id, live)
}

fn install_hooks(engine: &mut Engine, store: Arc<DurableLocalFileSystem>, interrupt: InterruptAt) {
    let mut guard = phase_state().lock().unwrap();
    *guard = PhaseState {
        store: Some(store),
        interrupt: Some(interrupt),
        after_expired: Vec::new(),
        after_manifests: Vec::new(),
    };
    drop(guard);
    engine.after_gc_expired_snapshots = Some(after_snapshots);
    engine.after_gc_stale_manifests = Some(after_manifests);
}

fn clear_hooks(engine: &mut Engine) {
    engine.after_gc_expired_snapshots = None;
    engine.after_gc_stale_manifests = None;
    phase_state().lock().unwrap().interrupt = None;
}

async fn run_interrupt_and_rerun(interrupt: InterruptAt) {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _lock = LOCK.lock().await;
    let (tmp, mut engine, store) = engine_with_local();
    let (_table, live) = prepare_table(&engine, store.as_ref()).await;
    install_hooks(&mut engine, Arc::clone(&store), interrupt);

    engine
        .collect_table_gc_at(future_now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();

    let snapshot = live
        .iter()
        .find(|path| path.contains("/snapshot/"))
        .cloned()
        .expect("live snapshot");
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(snapshot.as_str()))
            .await
            .is_ok(),
        "中断后当前 Snapshot 必须存在"
    );
    for path in &live {
        assert!(
            engine
                .object_store()
                .head(&ObjectPath::from(path.as_str()))
                .await
                .is_ok(),
            "中断后 Live 引用必须存在: {path}"
        );
    }

    if !local_s4_directory_sweep_supported() {
        drop(tmp);
        return;
    }

    let (after_expired, after_manifests) = {
        let guard = phase_state().lock().unwrap();
        (guard.after_expired.clone(), guard.after_manifests.clone())
    };
    match interrupt {
        InterruptAt::AfterExpiredSnapshots => {
            assert!(!after_expired.is_empty(), "阶段一钩子必须拍到目录清单");
            assert_eq!(
                count_kind(&after_expired, "/snapshot/"),
                1,
                "阶段一结束后只应留下当前 Snapshot: {after_expired:?}"
            );
            assert!(
                count_kind(&after_expired, "/manifest/") > 1
                    || after_expired
                        .iter()
                        .filter(|path| path.contains("/manifest/"))
                        .any(|path| !live.contains(path)),
                "阶段一不得先删非 Live Manifest: {after_expired:?}"
            );
            assert!(
                after_expired
                    .iter()
                    .any(|path| is_data(path) && !live.contains(path)),
                "阶段一不得先删非 Live 数据文件: {after_expired:?}"
            );
            assert_live_present(&after_expired, &live, "阶段一中断");
            assert!(
                after_manifests.is_empty(),
                "在阶段一中断后不得进入阶段二: {after_manifests:?}"
            );
        }
        InterruptAt::AfterStaleManifests => {
            assert!(!after_manifests.is_empty(), "阶段二钩子必须拍到目录清单");
            assert_eq!(
                count_kind(&after_expired, "/snapshot/"),
                1,
                "阶段一结束后只应留下当前 Snapshot: {after_expired:?}"
            );
            let stale_manifests = after_manifests
                .iter()
                .filter(|path| path.contains("/manifest/") && !live.contains(*path))
                .count();
            assert_eq!(
                stale_manifests, 0,
                "阶段二结束后非 Live Manifest 应已删除: {after_manifests:?}"
            );
            assert!(
                after_manifests
                    .iter()
                    .any(|path| is_data(path) && !live.contains(path)),
                "阶段二不得先删非 Live 数据文件: {after_manifests:?}"
            );
            assert_live_present(&after_manifests, &live, "阶段二中断");
        }
    }

    clear_hooks(&mut engine);
    engine
        .collect_table_gc_at(future_now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();

    let after = listed_objects(&store);
    assert_live_present(&after, &live, "重跑完成后");
    let prefix = prefix_from_snapshot_path(&snapshot).unwrap();
    for path in &after {
        if !path.starts_with(&prefix) {
            continue;
        }
        assert!(
            live.contains(path),
            "重跑完成后前缀内只应留下 Live 对象: {path}, live={live:?}, listed={after:?}"
        );
    }
    for path in &live {
        assert!(
            engine
                .object_store()
                .head(&ObjectPath::from(path.as_str()))
                .await
                .is_ok(),
            "重跑完成后 Live 引用必须存在: {path}"
        );
    }
    drop(tmp);
}

#[tokio::test]
async fn gc_interrupt_after_expired_snapshots_then_rerun_protects_live() {
    run_interrupt_and_rerun(InterruptAt::AfterExpiredSnapshots).await;
}

#[tokio::test]
async fn gc_interrupt_after_stale_manifests_then_rerun_protects_live() {
    run_interrupt_and_rerun(InterruptAt::AfterStaleManifests).await;
}
