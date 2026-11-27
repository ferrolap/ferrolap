//! 引擎路径上的泄漏 `#<n>` 收集测试。

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ferrolap_catalog::{BeginTxn, MemMetaStore, TxnKind, TxnManager};
use ferrolap_common::{Config, DbId, TableId};
use ferrolap_storage_api::{DurableLocalFileSystem, MemCommitter, MemEngine, StagedOrphanGcStats};
use object_store::ObjectStore;

use crate::{Engine, EngineStorage};

struct TempRoot(std::path::PathBuf);

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_root(tag: &str) -> TempRoot {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "ferrolap-q8-engine-{tag}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&path).unwrap();
    TempRoot(path)
}

fn write_file(path: &Path, mtime: SystemTime) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let mut file = File::create(path).unwrap();
    file.write_all(b"staging").unwrap();
    file.sync_all().unwrap();
    file.set_modified(mtime).unwrap();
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
    engine.attach_staged_orphan_gc(Arc::clone(&store));
    (tmp, engine, store)
}

#[tokio::test]
async fn memory_engine_open_leaves_staging_gc_idle() {
    let engine = Engine::open();
    let stats = engine.collect_staged_orphans().await.unwrap();
    assert_eq!(stats, StagedOrphanGcStats::default());
}

#[tokio::test]
async fn recover_deletes_leaked_staging_past_grace() {
    let (tmp, engine, store) = engine_with_local();
    let now = SystemTime::now();
    let expired = store.root().join("db_1/tbl_1/part.parquet#11");
    let fresh = store.root().join("db_1/tbl_1/part.parquet#12");
    write_file(
        &expired,
        now.checked_sub(Duration::from_secs(3 * 3600)).unwrap(),
    );
    write_file(&fresh, now.checked_sub(Duration::from_secs(60)).unwrap());

    engine.recover_on_startup().await.unwrap();

    assert!(!expired.exists(), "超过默认宽限期的泄漏暂存应被删除");
    assert!(fresh.exists(), "未过宽限期的暂存应保留");
    drop(tmp);
}

#[tokio::test]
async fn in_flight_prepare_protects_staging_past_injected_grace() {
    let (tmp, engine, store) = engine_with_local();
    engine
        .transactions
        .begin(BeginTxn {
            db: DbId(1),
            tables: vec![TableId(1)],
            kind: TxnKind::Insert,
            label: None,
            timeout: Duration::from_secs(30),
            ext: Default::default(),
        })
        .await
        .unwrap();

    let started = SystemTime::now();
    let now = started + Duration::from_secs(10);
    let grace = Duration::from_secs(1);
    let margin = Duration::from_secs(2);
    let protected = store.root().join("db_1/tbl_1/part.parquet#21");
    let unprotected = store.root().join("db_1/tbl_1/part.parquet#22");
    write_file(&protected, started);
    write_file(
        &unprotected,
        started.checked_sub(Duration::from_secs(3)).unwrap(),
    );

    let stats = engine
        .collect_staged_orphans_at(now, grace, margin)
        .await
        .unwrap();
    assert_eq!(stats.scanned, 2);
    assert_eq!(stats.deleted, 1);
    assert_eq!(stats.retained, 1);
    assert!(protected.exists(), "在途事务应保护仍落在余量窗口内的暂存");
    assert!(
        !unprotected.exists(),
        "已过宽限期且早于在途事务保护窗口的暂存应删除"
    );
    drop(tmp);
}

#[tokio::test]
async fn within_injected_grace_is_kept_even_without_protection() {
    let (tmp, engine, store) = engine_with_local();
    let now = SystemTime::now();
    let fresh = store.root().join("db_1/tbl_1/part.parquet#31");
    write_file(&fresh, now.checked_sub(Duration::from_secs(2)).unwrap());
    let stats = engine
        .collect_staged_orphans_at(now, Duration::from_secs(10), Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(stats.deleted, 0);
    assert_eq!(stats.retained, 1);
    assert!(fresh.exists());
    drop(tmp);
}
