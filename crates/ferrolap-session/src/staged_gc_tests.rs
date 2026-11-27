//! 引擎路径上的泄漏 `#<n>` 收集测试。

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, BeginTxn, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor, ListPage,
    MemMetaStore, MetaError, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore, ReadOptions,
    Revision, TxnKind, TxnManager, WatchStart, WatchStream,
};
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

fn unix_secs(now: SystemTime) -> u64 {
    now.duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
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

#[tokio::test]
async fn memory_engine_metrics_stay_zero_after_idle_collect() {
    let engine = Engine::open();
    let before = engine.staging_gc_metrics();
    engine.collect_staged_orphans().await.unwrap();
    let after = engine.staging_gc_metrics();
    assert_eq!(before, after);
    assert_eq!(after.scanned_total, 0);
    assert_eq!(after.deleted_total, 0);
    assert_eq!(after.retained_total, 0);
    assert_eq!(after.failed_total, 0);
    assert_eq!(after.rounds_skipped_total, 0);
    assert_eq!(after.last_run_timestamp_seconds, 0);
}

#[tokio::test]
async fn staging_gc_metrics_accumulate_completed_rounds() {
    let (tmp, engine, store) = engine_with_local();
    let now = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let expired = store.root().join("db_1/tbl_1/part.parquet#31");
    let fresh = store.root().join("db_1/tbl_1/part.parquet#32");
    write_file(
        &expired,
        now.checked_sub(Duration::from_secs(3 * 3600)).unwrap(),
    );
    write_file(&fresh, now.checked_sub(Duration::from_secs(60)).unwrap());

    let grace = Duration::from_secs(3600);
    let margin = Duration::from_secs(1);
    let first_started = unix_secs(SystemTime::now());
    let first = engine
        .collect_staged_orphans_at(now, grace, margin)
        .await
        .unwrap();
    let first_finished = unix_secs(SystemTime::now());
    assert_eq!(first.scanned, 2);
    assert_eq!(first.deleted, 1);
    assert_eq!(first.retained, 1);
    let after_first = engine.staging_gc_metrics();
    assert_eq!(after_first.scanned_total, 2);
    assert_eq!(after_first.deleted_total, 1);
    assert_eq!(after_first.retained_total, 1);
    assert_eq!(after_first.failed_total, 0);
    assert_eq!(after_first.rounds_skipped_total, 0);
    assert!(
        after_first.last_run_timestamp_seconds >= first_started
            && after_first.last_run_timestamp_seconds <= first_finished,
        "last_run 应为完成时刻，得到 {} 不在 [{first_started}, {first_finished}]",
        after_first.last_run_timestamp_seconds
    );
    assert_ne!(
        after_first.last_run_timestamp_seconds, 1_800_000_000,
        "last_run 不得写成收集判定用的 now"
    );

    let later = now + Duration::from_secs(10);
    let second_started = unix_secs(SystemTime::now());
    let second = engine
        .collect_staged_orphans_at(later, grace, margin)
        .await
        .unwrap();
    let second_finished = unix_secs(SystemTime::now());
    assert_eq!(second.deleted, 0);
    let after_second = engine.staging_gc_metrics();
    assert_eq!(
        after_second.scanned_total,
        first.scanned as u64 + second.scanned as u64
    );
    assert_eq!(
        after_second.deleted_total,
        first.deleted as u64 + second.deleted as u64
    );
    assert_eq!(
        after_second.retained_total,
        first.retained as u64 + second.retained as u64
    );
    assert!(
        after_second.last_run_timestamp_seconds >= second_started
            && after_second.last_run_timestamp_seconds <= second_finished,
        "第二轮 last_run 应为完成时刻，得到 {} 不在 [{second_started}, {second_finished}]",
        after_second.last_run_timestamp_seconds
    );
    drop(tmp);
}

struct ListGate {
    inner: MemMetaStore,
    fail: AtomicBool,
}

impl ListGate {
    fn new() -> Self {
        Self {
            inner: MemMetaStore::new(),
            fail: AtomicBool::new(false),
        }
    }

    fn fail_lists(&self) {
        self.fail.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl MetaStore for ListGate {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.inner.get(key, opt).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(MetaError::Internal("injected list failure".into()));
        }
        self.inner.list(range, limit, cursor, opt).await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        self.inner.write_batch(ops).await
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        self.inner.next_id(seq, n).await
    }

    fn limits(&self) -> MetaLimits {
        self.inner.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.inner.get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.inner.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.inner.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.inner.lease_revoke(id).await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.inner.watch(range, start).await
    }
}

fn engine_with_gated_list() -> (TempRoot, Engine, Arc<ListGate>) {
    let tmp = temp_root("gate");
    let store = Arc::new(DurableLocalFileSystem::open(&tmp.0).unwrap());
    let objects: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let metadata = Arc::new(ListGate::new());
    let memory_metadata = metadata.clone();
    let memory_objects = objects.clone();
    let engine =
        Engine::open_with_storage(&Config::default(), metadata.clone(), objects, move |_| {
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
    engine.attach_staged_orphan_gc(store);
    (tmp, engine, metadata)
}

#[tokio::test]
async fn skipped_round_does_not_update_last_run() {
    let (tmp, engine, gate) = engine_with_gated_list();
    let now = UNIX_EPOCH + Duration::from_secs(1_800_000_100);
    let grace = Duration::from_secs(3600);
    let margin = Duration::from_secs(1);
    engine
        .collect_staged_orphans_at(now, grace, margin)
        .await
        .unwrap();
    let after_ok = engine.staging_gc_metrics();
    assert_ne!(after_ok.last_run_timestamp_seconds, 0);
    assert_eq!(after_ok.rounds_skipped_total, 0);

    gate.fail_lists();
    let skipped = engine
        .collect_staged_orphans_at(now + Duration::from_secs(20), grace, margin)
        .await;
    assert!(
        skipped.is_err(),
        "读不到 oldest_active_start 时应跳过: {skipped:?}"
    );
    let after_skip = engine.staging_gc_metrics();
    assert_eq!(after_skip.rounds_skipped_total, 1);
    assert_eq!(
        after_skip.last_run_timestamp_seconds,
        after_ok.last_run_timestamp_seconds
    );
    assert_eq!(after_skip.scanned_total, after_ok.scanned_total);
    drop(tmp);
}

#[tokio::test]
async fn table_head_gauges_update_on_publish_and_drop() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT NOT NULL)")
        .await
        .unwrap();
    assert!(
        engine.table_head_gauges().entries().is_empty(),
        "建表未发布前不应有表头样本"
    );

    session
        .execute_sql("INSERT INTO t (id) VALUES (1)")
        .await
        .unwrap();
    let published = engine.table_head_gauges().entries();
    assert_eq!(published.len(), 1, "{published:?}");
    let (id, gauge) = published[0];
    // 标签值是 TableId 的十进制 u64，渲染格式由 HTTP 单测锁定。
    assert_ne!(id.0, 0);
    assert_eq!(gauge.num_files, 1, "{published:?}");
    assert_eq!(gauge.num_manifests, 1, "{published:?}");

    session.execute_sql("TRUNCATE TABLE t").await.unwrap();
    let truncated = engine.table_head_gauges().entries();
    assert_eq!(truncated.len(), 1, "{truncated:?}");
    assert_eq!(truncated[0].0, id);
    assert_eq!(truncated[0].1.num_files, 0, "{truncated:?}");
    assert_eq!(truncated[0].1.num_manifests, 0, "{truncated:?}");

    session.execute_sql("DROP TABLE t").await.unwrap();
    assert!(
        engine.table_head_gauges().entries().is_empty(),
        "DROP 后必须撤掉该 table_id 的样本: {:?}",
        engine.table_head_gauges().entries()
    );
}

#[tokio::test]
async fn table_head_gauges_cleared_after_drop_database() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT NOT NULL)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE TABLE u (id BIGINT NOT NULL)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t (id) VALUES (1)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO u (id) VALUES (2)")
        .await
        .unwrap();
    assert_eq!(engine.table_head_gauges().entries().len(), 2);

    session.execute_sql("DROP DATABASE db FORCE").await.unwrap();
    assert!(
        engine.table_head_gauges().entries().is_empty(),
        "DROP DATABASE 必须撤掉库内已发布表的样本: {:?}",
        engine.table_head_gauges().entries()
    );
}
