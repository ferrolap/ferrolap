//! 完整 S4 GC：快照过期、已发布孤儿、DROP / 无主前缀、指标与暂存回归。

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, BeginTxn, CatalogStore, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor,
    ListPage, MemMetaStore, MetaError, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore,
    ReadOptions, Revision, TableDropMarker, TxnKind, TxnManager, WatchStart, WatchStream,
    decode_table_drop, drop_table_key, encode_table_drop, orphan_table_key, table_head_key,
    table_key,
};
use ferrolap_common::{Config, DbId, TableId};
use ferrolap_protocol::QueryOutput;
use ferrolap_storage_api::{
    DurableLocalFileSystem, MemCommitter, MemEngine, StagedOrphanGcStats, decode_manifest,
    decode_snapshot, decode_table_head, encode_snapshot, is_unpublished_staging_name,
    local_s4_directory_sweep_supported, prefix_from_snapshot_path,
};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as ObjResult,
};
use uuid::Uuid;

use crate::{Engine, EngineStorage};

const RETENTION: Duration = Duration::from_secs(60);
const GRACE: Duration = Duration::from_secs(10);
const MARGIN: Duration = Duration::from_secs(2);

struct TempRoot(std::path::PathBuf);

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_root(tag: &str) -> TempRoot {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "ferrolap-s4-gc-{tag}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&path).unwrap();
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
    engine.attach_staged_orphan_gc(Arc::clone(&store));
    (tmp, engine, store)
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

async fn first_table(engine: &Engine) -> (DbId, TableId, String) {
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
    let prefix = prefix_from_snapshot_path(&head.snapshot_path).unwrap();
    (db.id, table.id, prefix)
}

async fn list_paths(store: &dyn ObjectStore, prefix: Option<&str>) -> Vec<String> {
    let location = prefix.map(|prefix| ObjectPath::from(prefix.trim_end_matches('/')));
    let mut stream = store.list(location.as_ref());
    let mut out = Vec::new();
    while let Some(meta) = stream.try_next().await.unwrap() {
        let path = meta.location.as_ref().to_owned();
        let name = path.rsplit('/').next().unwrap_or(path.as_str());
        if is_unpublished_staging_name(name) {
            continue;
        }
        out.push(path);
    }
    out.sort();
    out
}

async fn live_paths(
    store: &dyn ObjectStore,
    snapshot_path: &str,
    now: SystemTime,
    retention: Duration,
) -> BTreeSet<String> {
    let mut live = BTreeSet::new();
    let mut cursor = Some(snapshot_path.to_owned());
    let mut seen = BTreeSet::new();
    let mut is_latest = true;
    while let Some(path) = cursor.take() {
        if !seen.insert(path.clone()) {
            break;
        }
        let get = match store.get(&ObjectPath::from(path.as_str())).await {
            Ok(get) => get,
            Err(object_store::Error::NotFound { .. }) if !is_latest => {
                assert!(
                    !snapshot_in_retention(&path, None, now, retention),
                    "保留窗口内的父 Snapshot 必须存在: {path}"
                );
                break;
            }
            Err(err) => panic!("读取 Snapshot {path} 失败: {err}"),
        };
        let last_modified = SystemTime::from(get.meta.last_modified);
        let bytes = get
            .bytes()
            .await
            .unwrap_or_else(|err| panic!("读取 Snapshot 内容 {path} 失败: {err}"));
        let snapshot = decode_snapshot(&path, &bytes)
            .unwrap_or_else(|err| panic!("解码 Snapshot {path} 失败: {err}"));
        let keep = is_latest || snapshot_in_retention(&path, Some(last_modified), now, retention);
        let parent = snapshot.parent_path.clone();
        if keep {
            live.insert(path.clone());
            for manifest in &snapshot.manifests {
                live.insert(manifest.path.clone());
                let get = store
                    .get(&ObjectPath::from(manifest.path.as_str()))
                    .await
                    .unwrap_or_else(|err| {
                        panic!(
                            "保留 Snapshot 引用的 Manifest 必须存在 {}: {err}",
                            manifest.path
                        )
                    });
                let bytes = get.bytes().await.unwrap();
                let decoded = decode_manifest(&manifest.path, &bytes).unwrap();
                for file in decoded.files {
                    live.insert(file.path.clone());
                    if let Some(vector) = file.deletion_vector {
                        live.insert(vector.path);
                    }
                }
            }
        }
        is_latest = false;
        cursor = parent;
    }
    live
}

fn snapshot_in_retention(
    path: &str,
    last_modified: Option<SystemTime>,
    now: SystemTime,
    retention: Duration,
) -> bool {
    let created = uuid_created_at(path).or(last_modified);
    let Some(created) = created else {
        return false;
    };
    now.duration_since(created)
        .map(|age| age <= retention + MARGIN)
        .unwrap_or(true)
}

fn uuid_created_at(path: &str) -> Option<SystemTime> {
    let name = path.rsplit('/').next().unwrap_or(path);
    let stem = name.rsplit_once('.').map(|(stem, _)| stem).unwrap_or(name);
    let id = stem.split_once('_').map(|(_, id)| id).unwrap_or(stem);
    let uuid = id.parse::<Uuid>().ok()?;
    if uuid.get_version() != Some(uuid::Version::SortRand) {
        return None;
    }
    Some(UNIX_EPOCH + Duration::from_millis((uuid.as_u128() >> 80) as u64))
}

async fn current_snapshot_path(engine: &Engine, table: TableId) -> String {
    let raw = engine
        .metadata
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    decode_table_head(&raw).unwrap().snapshot_path
}

async fn assert_live_files_exist(engine: &Engine, table: TableId, now: SystemTime) {
    let path = current_snapshot_path(engine, table).await;
    let live = live_paths(engine.object_store().as_ref(), &path, now, RETENTION).await;
    for object in &live {
        assert!(
            engine
                .object_store()
                .head(&ObjectPath::from(object.as_str()))
                .await
                .is_ok(),
            "保留/当前 Snapshot 引用的文件必须存在: {object}"
        );
    }
}

fn future_now() -> SystemTime {
    SystemTime::now() + RETENTION + GRACE + MARGIN + Duration::from_secs(5)
}

fn local_s4_deletes_objects() -> bool {
    local_s4_directory_sweep_supported()
}

static SNAPSHOT_DELETE_HOOK_HIT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

async fn run_table_gc(engine: &Engine, now: SystemTime) {
    engine
        .collect_table_gc_at(now, RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
}

fn uuid_at(ts: SystemTime) -> Uuid {
    let duration = ts.duration_since(UNIX_EPOCH).unwrap();
    Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        duration.as_secs(),
        duration.subsec_nanos(),
    ))
}

async fn put_bytes(store: &dyn ObjectStore, path: &str, bytes: &[u8]) {
    store
        .put(&ObjectPath::from(path), bytes.to_vec().into())
        .await
        .unwrap();
}

#[cfg(unix)]
mod after_list_swap_helpers {
    use super::*;

    struct AfterListSwap {
        target: std::path::PathBuf,
        outside: std::path::PathBuf,
    }

    static AFTER_LIST_SWAP_LOCK: Mutex<()> = Mutex::new(());
    static AFTER_LIST_SWAP: Mutex<Option<AfterListSwap>> = Mutex::new(None);
    pub(super) static EMPTY_DIR_HOOK_FIRED: AtomicBool = AtomicBool::new(false);
    pub(super) static RELOCATE_HOOK_FIRED: AtomicBool = AtomicBool::new(false);
    pub(super) static RESIDUAL_HOOK_FIRED: AtomicBool = AtomicBool::new(false);

    pub(super) struct AfterListSwapGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    impl Drop for AfterListSwapGuard {
        fn drop(&mut self) {
            *AFTER_LIST_SWAP
                .lock()
                .unwrap_or_else(|err| err.into_inner()) = None;
        }
    }

    pub(super) fn install_after_list_swap(
        target: std::path::PathBuf,
        outside: std::path::PathBuf,
    ) -> AfterListSwapGuard {
        let lock = AFTER_LIST_SWAP_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        *AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(AfterListSwap { target, outside });
        EMPTY_DIR_HOOK_FIRED.store(false, Ordering::SeqCst);
        RELOCATE_HOOK_FIRED.store(false, Ordering::SeqCst);
        RESIDUAL_HOOK_FIRED.store(false, Ordering::SeqCst);
        AfterListSwapGuard { _lock: lock }
    }

    fn plant_decoy_tree(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).unwrap();
        for entry in fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let dest = dst.join(entry.file_name());
            let file_type = entry.file_type().unwrap();
            if file_type.is_dir() {
                plant_decoy_tree(&entry.path(), &dest);
            } else if file_type.is_file() {
                fs::write(&dest, b"decoy-outside").unwrap();
            }
        }
    }

    fn age_tree_files(path: &Path) {
        let aged = SystemTime::now() - Duration::from_secs(3600);
        if path.is_file() {
            let file = fs::File::options().write(true).open(path).unwrap();
            file.set_modified(aged).unwrap();
            return;
        }
        for entry in fs::read_dir(path).unwrap() {
            age_tree_files(&entry.unwrap().path());
        }
    }

    pub(super) fn replace_listed_dir_with_real_dir() {
        replace_listed_dir_with_real_dir_inner(false);
    }

    pub(super) fn replace_listed_dir_with_aged_real_dir() {
        replace_listed_dir_with_real_dir_inner(true);
    }

    pub(super) fn replace_listed_dir_with_empty_real_dir() {
        let Some(plan) = AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        else {
            return;
        };
        let backup = {
            let mut path = plan.target.clone();
            let mut name = plan.target.file_name().unwrap().to_os_string();
            name.push(".bak");
            path.set_file_name(name);
            path
        };
        if plan.target.exists() {
            fs::rename(&plan.target, &backup).unwrap();
        }
        fs::create_dir_all(&plan.target).unwrap();
    }

    pub(super) fn relocate_listed_dir() {
        RELOCATE_HOOK_FIRED.store(true, Ordering::SeqCst);
        let plan = AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let Some(plan) = plan.as_ref() else {
            return;
        };
        if !plan.target.exists() {
            return;
        }
        let backup = {
            let mut path = plan.target.clone();
            let mut name = plan.target.file_name().unwrap().to_os_string();
            name.push(".bak");
            path.set_file_name(name);
            path
        };
        fs::rename(&plan.target, &backup).unwrap();
    }

    pub(super) fn plant_empty_dir_when_target_missing() {
        EMPTY_DIR_HOOK_FIRED.store(true, Ordering::SeqCst);
        let Some(plan) = AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        else {
            return;
        };
        assert!(
            !plan.target.exists(),
            "换入新空目录前，旧前缀路径必须已经缺失"
        );
        fs::create_dir_all(&plan.target).unwrap();
    }

    /// 最终残留检查窗口用：即使源目录已被清空，也在原路径放入带对象的新目录。
    pub(super) fn replace_listed_dir_with_populated_real_dir_and_record() {
        RESIDUAL_HOOK_FIRED.store(true, Ordering::SeqCst);
        replace_listed_dir_with_populated_real_dir();
    }

    pub(super) fn replace_listed_dir_with_populated_real_dir() {
        let Some(plan) = AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        else {
            return;
        };
        let backup = {
            let mut path = plan.target.clone();
            let mut name = plan.target.file_name().unwrap().to_os_string();
            name.push(".bak");
            path.set_file_name(name);
            path
        };
        if plan.target.exists() {
            let _ = fs::rename(&plan.target, &backup);
        }
        fs::create_dir_all(plan.target.join("data")).unwrap();
        fs::write(
            plan.target.join("data").join("decoy-residual.bin"),
            b"decoy-residual",
        )
        .unwrap();
    }

    fn replace_listed_dir_with_real_dir_inner(age: bool) {
        let Some(plan) = AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        else {
            return;
        };
        plant_decoy_tree(&plan.target, &plan.outside);
        let backup = {
            let mut path = plan.target.clone();
            let mut name = plan.target.file_name().unwrap().to_os_string();
            name.push(".bak");
            path.set_file_name(name);
            path
        };
        fs::rename(&plan.target, &backup).unwrap();
        fs::create_dir_all(&plan.target).unwrap();
        for entry in fs::read_dir(&plan.outside).unwrap() {
            let entry = entry.unwrap();
            let dest = plan.target.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                plant_decoy_tree(&entry.path(), &dest);
            } else if entry.file_type().unwrap().is_file() {
                fs::copy(entry.path(), dest).unwrap();
            }
        }
        if age {
            age_tree_files(&plan.target);
            age_tree_files(&plan.outside);
        }
    }

    pub(super) fn replace_listed_dir_with_symlink() {
        let Some(plan) = AFTER_LIST_SWAP
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        else {
            return;
        };
        plant_decoy_tree(&plan.target, &plan.outside);
        let backup = {
            let mut path = plan.target.clone();
            let mut name = plan.target.file_name().unwrap().to_os_string();
            name.push(".bak");
            path.set_file_name(name);
            path
        };
        fs::rename(&plan.target, &backup).unwrap();
        std::os::unix::fs::symlink(&plan.outside, &plan.target).unwrap();
    }
}

#[cfg(unix)]
use after_list_swap_helpers::*;

#[derive(Debug)]
struct HoldGate {
    hold_data: AtomicBool,
}

impl HoldGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            hold_data: AtomicBool::new(false),
        })
    }

    fn set(&self, hold: bool) {
        self.hold_data.store(hold, Ordering::SeqCst);
    }
}

impl Drop for HoldGate {
    fn drop(&mut self) {
        self.hold_data.store(false, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct HoldStore {
    inner: InMemory,
    gate: Arc<HoldGate>,
}

impl std::fmt::Display for HoldStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HoldStore")
    }
}

impl HoldStore {
    async fn wait_if_held(&self, location: &ObjectPath) {
        if !self.gate.hold_data.load(Ordering::SeqCst) {
            return;
        }
        if !location.as_ref().contains("/data/") {
            return;
        }
        while self.gate.hold_data.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[async_trait]
impl ObjectStore for HoldStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> ObjResult<GetResult> {
        self.wait_if_held(location).await;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<ObjectPath>>,
    ) -> BoxStream<'static, ObjResult<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> ObjResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn engine_with_hold() -> (Engine, Arc<HoldGate>) {
    let gate = HoldGate::new();
    let store = Arc::new(HoldStore {
        inner: InMemory::new(),
        gate: Arc::clone(&gate),
    });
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
    (engine, gate)
}

async fn wait_for_pin(
    query: &mut (impl std::future::Future + Unpin),
    engine: &Engine,
    table: TableId,
    path: &str,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        tokio::select! {
            biased;
            _ = &mut *query => {
                panic!("查询在登记 pin 或扫描结束前就返回了");
            }
            _ = tokio::time::sleep(Duration::from_millis(5)) => {
                if engine.snapshot_pins().pinned_paths(table).contains(path) {
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "查询未在超时前登记 pin"
                );
            }
        }
    }
}

#[tokio::test]
async fn memory_gc_expires_old_snapshots_and_keeps_latest_live_files() {
    let engine = Engine::open();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    insert_row(&session, 2).await;
    let (_, table, prefix) = first_table(&engine).await;
    assert_live_files_exist(&engine, table, SystemTime::now()).await;
    let before = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
    assert!(
        before
            .iter()
            .filter(|path| path.contains("/snapshot/"))
            .count()
            >= 2,
        "写入两次后应有多个 Snapshot: {before:?}"
    );

    run_table_gc(&engine, future_now()).await;
    assert_live_files_exist(&engine, table, future_now()).await;
    let after = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
    let snapshots: Vec<_> = after
        .iter()
        .filter(|path| path.contains("/snapshot/"))
        .cloned()
        .collect();
    assert_eq!(snapshots.len(), 1, "过期后应只保留最新 Snapshot: {after:?}");
    let current = current_snapshot_path(&engine, table).await;
    assert_eq!(snapshots[0], current);
    let live = live_paths(
        engine.object_store().as_ref(),
        &current,
        future_now(),
        RETENTION,
    )
    .await;
    for path in &after {
        assert!(live.contains(path), "宽限期外未引用文件应被删除: {path}");
    }
    let entries = engine.table_gc_metrics().entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, table);
    assert_eq!(entries[0].1.retained_snapshots, 1);
    assert_eq!(entries[0].1.orphan_files, 0);
}

#[tokio::test]
async fn local_truncate_then_gc_reclaims_old_files() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    insert_row(&session, 2).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("TRUNCATE TABLE T").await.unwrap();
    assert_live_files_exist(&engine, table, SystemTime::now()).await;
    run_table_gc(&engine, future_now()).await;
    assert_live_files_exist(&engine, table, future_now()).await;
    if local_s4_deletes_objects() {
        let after = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
        let current = current_snapshot_path(&engine, table).await;
        let live = live_paths(
            engine.object_store().as_ref(),
            &current,
            future_now(),
            RETENTION,
        )
        .await;
        for path in &after {
            assert!(live.contains(path), "TRUNCATE 后过期文件应被回收: {path}");
        }
        assert!(
            !after.iter().any(|path| path.contains("/data/")),
            "空 Snapshot 不应再引用数据文件: {after:?}"
        );
    }
    drop(tmp);
}

#[tokio::test]
async fn pinned_snapshot_is_not_deleted() {
    let (engine, gate) = engine_with_hold();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, _) = first_table(&engine).await;
    let first = current_snapshot_path(&engine, table).await;
    gate.set(true);
    let mut query = std::pin::pin!(session.execute_sql("SELECT Id FROM T"));
    wait_for_pin(&mut query, &engine, table, &first).await;
    let writer = engine.open_embedded_session();
    writer.execute_sql("USE Db").await.unwrap();
    insert_row(&writer, 2).await;
    run_table_gc(&engine, future_now()).await;
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(first.as_str()))
            .await
            .is_ok(),
        "被查询固定的 Snapshot 不得删除"
    );
    let current = current_snapshot_path(&engine, table).await;
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(current.as_str()))
            .await
            .is_ok()
    );
    let snapshots = list_paths(engine.object_store().as_ref(), None)
        .await
        .into_iter()
        .filter(|path| path.contains("/snapshot/"))
        .count();
    assert_eq!(snapshots, 2, "固定 Snapshot 与最新 Snapshot 都应保留");
    gate.set(false);
    let QueryOutput::Rows { .. } = query.await.unwrap() else {
        panic!("SELECT 应返回行流");
    };
}

#[tokio::test]
async fn table_gc_keeps_in_window_ancestor_reached_via_expired_parent() {
    let engine = Engine::open();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    drop(session);

    let now = SystemTime::now();
    let a_created = now - Duration::from_secs(30);
    let b_created = now - Duration::from_secs(120);
    let a_path = format!(
        "{prefix}snapshot/00000000000000000000_{}.json",
        uuid_at(a_created)
    );
    let b_path = format!(
        "{prefix}snapshot/00000000000000000000_{}.json",
        uuid_at(b_created)
    );
    let current = current_snapshot_path(&engine, table).await;

    let snapshot_a = ferrolap_storage_api::Snapshot {
        format_version: ferrolap_storage_api::SNAPSHOT_FORMAT_VERSION,
        snapshot_id: uuid_at(a_created),
        table_id: table,
        version: ferrolap_common::Version(1),
        parent_version: None,
        parent_path: None,
        schema_version: 0,
        timestamp_ms: 0,
        operation: ferrolap_storage_api::SnapshotOp::Create,
        manifests: Vec::new(),
        summary: ferrolap_storage_api::TableSummary {
            num_rows: 0,
            bytes: 0,
            num_files: 0,
            num_manifests: 0,
            columns: Vec::new(),
        },
        properties: Default::default(),
    };
    put_bytes(
        engine.object_store().as_ref(),
        &a_path,
        &encode_snapshot(&snapshot_a).unwrap(),
    )
    .await;

    let mut snapshot_b = snapshot_a.clone();
    snapshot_b.snapshot_id = uuid_at(b_created);
    snapshot_b.version = ferrolap_common::Version(2);
    snapshot_b.parent_path = Some(a_path.clone());
    snapshot_b.parent_version = Some(ferrolap_common::Version(1));
    put_bytes(
        engine.object_store().as_ref(),
        &b_path,
        &encode_snapshot(&snapshot_b).unwrap(),
    )
    .await;

    let current_bytes = engine
        .object_store()
        .get(&ObjectPath::from(current.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let mut current_snapshot = decode_snapshot(&current, &current_bytes).unwrap();
    current_snapshot.parent_path = Some(b_path.clone());
    put_bytes(
        engine.object_store().as_ref(),
        &current,
        &encode_snapshot(&current_snapshot).unwrap(),
    )
    .await;

    run_table_gc(&engine, now).await;
    run_table_gc(&engine, now).await;
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(a_path.as_str()))
            .await
            .is_ok(),
        "UUIDv7 逆序时，仍在保留窗口内的祖先快照不得在两轮 GC 后被删除"
    );
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(b_path.as_str()))
            .await
            .is_ok(),
        "通往窗口内祖先的已过期中间快照本轮应作为桥梁保留"
    );
}

#[tokio::test]
async fn files_newer_than_oldest_active_start_are_kept() {
    let engine = Engine::open();
    let _session = prepare(&engine).await;
    let (_, _table, prefix) = first_table(&engine).await;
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
    let orphan = format!("{prefix}data/{}.arrow", uuid_at(started));
    put_bytes(engine.object_store().as_ref(), &orphan, b"in-flight").await;
    engine
        .collect_table_gc_at(
            started + GRACE + MARGIN + Duration::from_secs(1),
            RETENTION,
            GRACE,
            MARGIN,
        )
        .await
        .unwrap();
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(orphan.as_str()))
            .await
            .is_ok(),
        "晚于 oldest_active_start 的文件不得删除"
    );
    let entries = engine.table_gc_metrics().entries();
    assert_eq!(entries.len(), 1);
    assert!(
        entries[0].1.orphan_files >= 1,
        "受 oldest_active_start 保护但仍超宽限期的已发布对象应计入孤儿: {:?}",
        entries[0].1
    );
    assert!(
        entries[0].1.last_success_timestamp_seconds > 0,
        "本轮无删除失败时应刷新 last_success"
    );
}

#[tokio::test]
async fn published_orphan_past_grace_is_deleted() {
    let engine = Engine::open();
    let _session = prepare(&engine).await;
    let (_, table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let orphan = format!("{prefix}data/{}.arrow", uuid_at(created));
    put_bytes(engine.object_store().as_ref(), &orphan, b"orphan").await;
    run_table_gc(&engine, SystemTime::now()).await;
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(orphan.as_str()))
            .await
            .is_err(),
        "超过宽限期且不在 Live(R) 的已发布对象应删除"
    );
    assert_live_files_exist(&engine, table, SystemTime::now()).await;
}

#[tokio::test]
async fn drop_prefix_is_reclaimed_only_after_retention_and_tombstone_waits() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let marker = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("g/drop marker");
    let marker = decode_table_drop(&marker).unwrap();
    assert_eq!(marker.storage_prefix, prefix);
    assert!(
        !list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty(),
        "刚 DROP 时对象应仍在"
    );

    let dropped = UNIX_EPOCH + Duration::from_millis(marker.dropped_ms);
    engine
        .collect_drop_gc_at(dropped + Duration::from_secs(1), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "未过 snapshot_retention 不得清掉 g/drop"
    );
    assert!(
        !list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty()
    );

    engine
        .collect_drop_gc_at(
            dropped + RETENTION + Duration::from_secs(1),
            RETENTION,
            GRACE,
            MARGIN,
        )
        .await
        .unwrap();
    if local_s4_deletes_objects() {
        assert!(
            list_paths(engine.object_store().as_ref(), Some(&prefix))
                .await
                .is_empty(),
            "保留期之后应删净前缀"
        );
        assert!(
            engine
                .metadata
                .get(drop_table_key(table).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_none(),
            "前缀删净后才删除 g/drop"
        );
    } else {
        assert!(
            !list_paths(engine.object_store().as_ref(), Some(&prefix))
                .await
                .is_empty(),
            "无法锚定句柄的平台不得删除前缀对象"
        );
        assert!(
            engine
                .metadata
                .get(drop_table_key(table).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_some(),
            "无法安全清扫时应保留 DROP 墓碑"
        );
    }
    drop(tmp);
}

#[tokio::test]
async fn incomplete_drop_keeps_tombstone_for_retry() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    let old = encode_table_drop(&TableDropMarker::new(
        marker.db_id,
        1,
        marker.storage_prefix.clone(),
    ))
    .unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(old),
        }])
        .await
        .unwrap();

    let dir = tmp.0.join(prefix.trim_end_matches('/'));
    set_tree_readonly(&dir, true);
    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "删除失败时必须保留 g/drop 墓碑"
    );
    assert!(
        !list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty(),
        "删除失败后前缀对象应仍在，以便重试"
    );
    set_tree_readonly(&dir, false);
    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    if local_s4_deletes_objects() {
        assert!(
            list_paths(engine.object_store().as_ref(), Some(&prefix))
                .await
                .is_empty(),
            "重试成功后应删净前缀"
        );
        assert!(
            engine
                .metadata
                .get(drop_table_key(table).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_none(),
            "前缀删净后才删除 g/drop"
        );
    } else {
        assert!(
            engine
                .metadata
                .get(drop_table_key(table).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_some(),
            "无法锚定句柄的平台应保留 DROP 墓碑"
        );
    }
    drop(tmp);
}

fn set_tree_readonly(path: &std::path::Path, readonly: bool) {
    if path.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            set_tree_readonly(&entry.unwrap().path(), readonly);
        }
    }
    if path.exists() {
        let mut perms = fs::metadata(path).unwrap().permissions();
        perms.set_readonly(readonly);
        fs::set_permissions(path, perms).unwrap();
    }
}

async fn put_unowned_snapshot(
    store: &dyn ObjectStore,
    prefix: &str,
    created: SystemTime,
) -> String {
    let id = uuid_at(created);
    let path = format!("{prefix}snapshot/00000000000000000000_{id}.json");
    let snapshot = ferrolap_storage_api::Snapshot {
        format_version: ferrolap_storage_api::SNAPSHOT_FORMAT_VERSION,
        snapshot_id: id,
        table_id: table_id_from_prefix(prefix),
        version: ferrolap_common::Version(0),
        parent_version: None,
        parent_path: None,
        schema_version: 0,
        timestamp_ms: 0,
        operation: ferrolap_storage_api::SnapshotOp::Create,
        manifests: Vec::new(),
        summary: ferrolap_storage_api::TableSummary {
            num_rows: 0,
            bytes: 0,
            num_files: 0,
            num_manifests: 0,
            columns: Vec::new(),
        },
        properties: Default::default(),
    };
    put_bytes(store, &path, &encode_snapshot(&snapshot).unwrap()).await;
    path
}

fn table_id_from_prefix(prefix: &str) -> TableId {
    let digits = prefix
        .trim_end_matches('/')
        .rsplit_once('/')
        .unwrap()
        .1
        .strip_prefix("tbl_")
        .unwrap();
    TableId(digits.parse().unwrap())
}

#[tokio::test]
async fn unowned_prefix_is_deleted_only_after_tombstone_batch() {
    let engine = Engine::open();
    // 先建一个库，让 db_ 前缀与 catalog 中的库对应；无主表使用未登记的 table_id。
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    let dbs = engine.catalog.list_databases().await.unwrap();
    let db = dbs.into_iter().find(|db| db.name == "Db").unwrap();
    let prefix = format!("db_{}/tbl_999/", db.id.0);
    let created = SystemTime::now() - Duration::from_secs(120);
    put_unowned_snapshot(engine.object_store().as_ref(), &prefix, created).await;

    let stats = engine
        .collect_unowned_prefix_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(!stats.skipped);
    assert!(
        stats.deleted >= 1 || stats.resumed >= 1,
        "墓碑成功后应删除无主前缀: {stats:?}"
    );
    assert!(
        list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty(),
        "无主前缀对象应被删除"
    );
    assert!(
        engine
            .metadata
            .get(
                orphan_table_key(TableId(999)).as_slice(),
                ReadOptions::default()
            )
            .await
            .unwrap()
            .is_some(),
        "墓碑须永久保留"
    );
}

fn orphan_put_table_id(ops: &[MetaOp]) -> Option<TableId> {
    for op in ops {
        if let MetaOp::Put { key, .. } = op {
            let rest = key.as_slice().strip_prefix(b"g/orphan/")?;
            let bytes: [u8; 8] = rest.try_into().ok()?;
            return Some(TableId(u64::from_be_bytes(bytes)));
        }
    }
    None
}

struct ConflictOnOrphan {
    inner: MemMetaStore,
    tripped: AtomicBool,
}

#[async_trait]
impl MetaStore for ConflictOnOrphan {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.inner.get(key, opt).await
    }
    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.inner.get_many(keys, opt).await
    }
    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.inner.list(range, limit, cursor, opt).await
    }
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        if let Some(table) = orphan_put_table_id(&ops) {
            // 仅对第一次墓碑批次注入真实 Expect 冲突，以便断言本轮会提前结束。
            if !self.tripped.swap(true, Ordering::SeqCst) {
                self.inner
                    .write_batch(vec![MetaOp::Put {
                        key: table_key(table),
                        value: Bytes::from_static(b"concurrent-create"),
                    }])
                    .await?;
            }
        }
        self.inner.write_batch(ops).await
    }
    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<std::ops::Range<u64>> {
        self.inner.next_id(seq, n).await
    }
    fn limits(&self) -> MetaLimits {
        self.inner.limits()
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

#[tokio::test]
async fn unowned_prefix_conflict_does_not_delete() {
    let metadata = Arc::new(ConflictOnOrphan {
        inner: MemMetaStore::new(),
        tripped: AtomicBool::new(false),
    });
    let engine = Engine::open_with_config_and_store(&Config::default(), metadata).unwrap();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    let dbs = engine.catalog.list_databases().await.unwrap();
    let db = dbs.into_iter().find(|db| db.name == "Db").unwrap();
    let prefix_a = format!("db_{}/tbl_999/", db.id.0);
    let prefix_b = format!("db_{}/tbl_998/", db.id.0);
    let created = SystemTime::now() - Duration::from_secs(120);
    put_unowned_snapshot(engine.object_store().as_ref(), &prefix_a, created).await;
    put_unowned_snapshot(engine.object_store().as_ref(), &prefix_b, created).await;
    let stats = engine
        .collect_unowned_prefix_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(stats.conflicts >= 1, "批次冲突应放弃本轮: {stats:?}");
    assert!(
        stats.skipped,
        "墓碑批次失败后不得继续处理后续前缀: {stats:?}"
    );
    assert_eq!(stats.deleted, 0);
    for prefix in [&prefix_a, &prefix_b] {
        assert!(
            !list_paths(engine.object_store().as_ref(), Some(prefix))
                .await
                .is_empty(),
            "冲突时不得删除前缀对象: {prefix}"
        );
        let table = table_id_from_prefix(prefix);
        assert!(
            engine
                .metadata
                .get(orphan_table_key(table).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_none(),
            "批次冲突后不得给后续前缀写墓碑: {prefix}"
        );
    }
}

struct FailingGetMany {
    inner: MemMetaStore,
    fail: AtomicBool,
    fail_confirm: AtomicBool,
}

#[async_trait]
impl MetaStore for FailingGetMany {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        if self.fail.load(Ordering::SeqCst) && key.starts_with(b"t/head/") {
            return Err(MetaError::Internal("injected head read failure".into()));
        }
        self.inner.get(key, opt).await
    }
    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        if self.fail_confirm.swap(false, Ordering::SeqCst) {
            return Err(MetaError::Internal("injected confirm read failure".into()));
        }
        self.inner.get_many(keys, opt).await
    }
    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        if self.fail.load(Ordering::SeqCst) && range_is_catalog(&range) {
            return Err(MetaError::Internal("injected list failure".into()));
        }
        self.inner.list(range, limit, cursor, opt).await
    }
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        self.inner.write_batch(ops).await
    }
    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<std::ops::Range<u64>> {
        self.inner.next_id(seq, n).await
    }
    fn limits(&self) -> MetaLimits {
        self.inner.limits()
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

fn range_is_catalog(_range: &KeyRange) -> bool {
    true
}

#[tokio::test]
async fn skip_when_current_snapshot_unreadable() {
    let engine = Engine::open();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    let current = current_snapshot_path(&engine, table).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let orphan = format!("{prefix}data/{}.arrow", uuid_at(created));
    put_bytes(engine.object_store().as_ref(), &orphan, b"orphan").await;
    engine
        .object_store()
        .delete(&ObjectPath::from(current.as_str()))
        .await
        .unwrap();
    let before = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
    let stats = engine
        .collect_table_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(stats.tables_skipped >= 1);
    let after = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
    assert_eq!(before, after, "读不到当前 Snapshot 时本轮不得删除");
}

#[tokio::test]
async fn skip_unowned_when_metastore_list_fails() {
    let metadata = Arc::new(FailingGetMany {
        inner: MemMetaStore::new(),
        fail: AtomicBool::new(false),
        fail_confirm: AtomicBool::new(false),
    });
    let engine = Engine::open_with_config_and_store(
        &Config::default(),
        metadata.clone() as Arc<dyn MetaStore>,
    )
    .unwrap();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    let dbs = engine.catalog.list_databases().await.unwrap();
    let db = dbs.into_iter().find(|db| db.name == "Db").unwrap();
    let prefix = format!("db_{}/tbl_999/", db.id.0);
    let created = SystemTime::now() - Duration::from_secs(120);
    put_unowned_snapshot(engine.object_store().as_ref(), &prefix, created).await;
    metadata.fail.store(true, Ordering::SeqCst);
    let stats = engine
        .collect_unowned_prefix_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(stats.skipped, "读不到 MetaStore 应跳过: {stats:?}");
    assert!(
        !list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty(),
        "跳过时不得删除"
    );
}

#[tokio::test]
async fn staging_gc_and_metrics_are_unchanged_and_distinct_from_s4() {
    let (tmp, engine, store) = engine_with_local();
    let now = SystemTime::now();
    let expired = store.root().join("db_1/tbl_1/part.parquet#41");
    fs::create_dir_all(expired.parent().unwrap()).unwrap();
    fs::write(&expired, b"staging").unwrap();
    let file = fs::File::open(&expired).unwrap();
    file.set_modified(now.checked_sub(Duration::from_secs(3 * 3600)).unwrap())
        .unwrap();
    let stats = engine
        .collect_staged_orphans_at(now, Duration::from_secs(3600), Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(
        stats,
        StagedOrphanGcStats {
            scanned: 1,
            deleted: 1,
            retained: 0,
            failed: 0,
        }
    );
    assert!(!expired.exists());
    let snapshot = engine.staging_gc_metrics();
    assert_eq!(snapshot.scanned_total, 1);
    assert_eq!(snapshot.deleted_total, 1);
    assert_eq!(
        engine.table_gc_metrics().entries().len(),
        0,
        "暂存 GC 不得写入 Live(R) 孤儿指标"
    );
    drop(tmp);
}

#[tokio::test]
async fn s4_gauges_are_distinct_from_table_head_and_staging() {
    let engine = Engine::open();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    run_table_gc(&engine, SystemTime::now()).await;
    let gc = engine.table_gc_metrics().entries();
    let head = engine.table_head_gauges().entries();
    assert_eq!(gc.len(), 1);
    assert_eq!(head.len(), 1);
    assert_eq!(gc[0].0, head[0].0);
    // 表头是当前 Snapshot 的 summary；Live(R) 至少包含当前，也可能更多。
    assert!(gc[0].1.live_files >= u64::from(head[0].1.num_files));
    assert!(gc[0].1.live_manifests >= u64::from(head[0].1.num_manifests));
    assert_eq!(engine.staging_gc_metrics().deleted_total, 0);
    assert_eq!(gc[0].1.orphan_files, 0);
}

#[tokio::test]
async fn property_alternating_writes_truncate_kill_and_gc() {
    for seed in 1u64..=8 {
        let engine = Engine::open();
        let session = prepare(&engine).await;
        let (_, table, prefix) = first_table(&engine).await;
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for step in 0..12 {
            rng = rng.rotate_left(7) ^ (step as u64).wrapping_mul(17);
            match rng % 5 {
                0 | 1 => insert_row(&session, step).await,
                2 => {
                    session
                        .execute_sql("TRUNCATE TABLE T")
                        .await
                        .expect("属性测试中 TRUNCATE 应成功");
                }
                3 => {
                    // 等到写入事务进入 PREPARE 后再丢弃 Future，中断尚未发布的提交。
                    let head_before = current_snapshot_path(&engine, table).await;
                    let mut insert = Box::pin(session.execute_sql(
                        "INSERT INTO T (Id) SELECT n FROM generate_series(1, 1000000) AS numbers(n)",
                    ));
                    let mut prepared = false;
                    for _ in 0..10_000 {
                        match futures::poll!(&mut insert) {
                            Poll::Ready(Ok(_)) => panic!(
                                "kill 分支应在提交前中断，INSERT 却已完成 seed={seed} step={step}"
                            ),
                            Poll::Ready(Err(err)) => panic!(
                                "kill 分支应在提交前中断，INSERT 却已失败: {err} seed={seed} step={step}"
                            ),
                            Poll::Pending => {}
                        }
                        if engine
                            .transactions
                            .oldest_active_start()
                            .await
                            .unwrap()
                            .is_some()
                        {
                            prepared = true;
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                    assert!(
                        prepared,
                        "kill 分支应在写入进入 PREPARE 后中断 seed={seed} step={step}"
                    );
                    drop(insert);
                    let head_after = current_snapshot_path(&engine, table).await;
                    assert_eq!(
                        head_before, head_after,
                        "中断写入不得发布新表头 seed={seed} step={step}"
                    );
                }
                _ => run_table_gc(&engine, SystemTime::now()).await,
            }
            assert_live_files_exist(&engine, table, SystemTime::now()).await;
        }
        let current = current_snapshot_path(&engine, table).await;
        let expected = live_paths(
            engine.object_store().as_ref(),
            &current,
            future_now(),
            RETENTION,
        )
        .await;
        run_table_gc(&engine, future_now()).await;
        for path in &expected {
            assert!(
                engine
                    .object_store()
                    .head(&ObjectPath::from(path.as_str()))
                    .await
                    .is_ok(),
                "GC 前已记录的保留引用不得被删: {path} seed={seed}"
            );
        }
        let after = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
        for path in after {
            assert!(
                expected.contains(&path),
                "GC 后不得留下宽限期外未引用文件: {path} seed={seed}"
            );
        }
    }
}

#[tokio::test]
async fn memory_engine_open_stays_on_memory_and_idle_s4_is_safe() {
    let engine = Engine::open();
    let stats = engine.collect_table_gc().await.unwrap();
    assert_eq!(stats.tables_processed, 0);
    let unowned = engine.collect_unowned_prefix_gc().await.unwrap();
    assert!(!unowned.skipped || unowned.listed_prefixes == 0);
    assert!(engine.table_gc_metrics().entries().is_empty());
}

#[tokio::test]
async fn drop_waits_for_pinned_query() {
    let (engine, gate) = engine_with_hold();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    let pinned = current_snapshot_path(&engine, table).await;
    gate.set(true);
    let mut query = std::pin::pin!(session.execute_sql("SELECT Id FROM T"));
    wait_for_pin(&mut query, &engine, table, &pinned).await;
    let dropper = engine.open_embedded_session();
    dropper.execute_sql("USE Db").await.unwrap();
    dropper.execute_sql("DROP TABLE T").await.unwrap();
    engine
        .collect_drop_gc_at(future_now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(pinned.as_str()))
            .await
            .is_ok(),
        "仍被查询固定的 DROP 前缀不得回收"
    );
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "查询仍固定时须保留 g/drop 以便重试"
    );
    gate.set(false);
    let QueryOutput::Rows { .. } = query.await.unwrap() else {
        panic!("SELECT 应返回行流");
    };
    engine
        .collect_drop_gc_at(future_now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty(),
        "查询结束后应收回 DROP 前缀"
    );
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn skip_when_parent_snapshot_is_unreadable() {
    let engine = Engine::open();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    let parent = current_snapshot_path(&engine, table).await;
    insert_row(&session, 2).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let orphan = format!("{prefix}data/{}.arrow", uuid_at(created));
    put_bytes(engine.object_store().as_ref(), &orphan, b"orphan").await;
    put_bytes(engine.object_store().as_ref(), &parent, b"not-a-snapshot").await;
    let before = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
    let stats = engine
        .collect_table_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(stats.tables_skipped >= 1);
    let after = list_paths(engine.object_store().as_ref(), Some(&prefix)).await;
    assert_eq!(before, after, "父 Snapshot 解码失败时本轮不得删除");
}

#[tokio::test]
async fn expired_snapshot_within_grace_keeps_its_references() {
    let engine = Engine::open();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, _) = first_table(&engine).await;
    let first = current_snapshot_path(&engine, table).await;
    insert_row(&session, 2).await;
    let refs = live_paths(
        engine.object_store().as_ref(),
        &first,
        SystemTime::now(),
        Duration::from_secs(24 * 3600),
    )
    .await;
    let retention = Duration::from_secs(5);
    let grace = Duration::from_secs(3600);
    let now = SystemTime::now() + retention + MARGIN + Duration::from_secs(1);
    engine
        .collect_table_gc_at(now, retention, grace, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(first.as_str()))
            .await
            .is_ok(),
        "过保留期但仍在宽限期内的 Snapshot 不得删除"
    );
    for path in refs {
        assert!(
            engine
                .object_store()
                .head(&ObjectPath::from(path.as_str()))
                .await
                .is_ok(),
            "宽限期内过期 Snapshot 引用的文件不得先删: {path}"
        );
    }
    assert_live_files_exist(&engine, table, now).await;
}

#[tokio::test]
async fn skip_unowned_when_confirm_read_fails() {
    let metadata = Arc::new(FailingGetMany {
        inner: MemMetaStore::new(),
        fail: AtomicBool::new(false),
        fail_confirm: AtomicBool::new(false),
    });
    let engine = Engine::open_with_config_and_store(
        &Config::default(),
        metadata.clone() as Arc<dyn MetaStore>,
    )
    .unwrap();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    let dbs = engine.catalog.list_databases().await.unwrap();
    let db = dbs.into_iter().find(|db| db.name == "Db").unwrap();
    let prefix_a = format!("db_{}/tbl_999/", db.id.0);
    let prefix_b = format!("db_{}/tbl_998/", db.id.0);
    let created = SystemTime::now() - Duration::from_secs(120);
    put_unowned_snapshot(engine.object_store().as_ref(), &prefix_a, created).await;
    put_unowned_snapshot(engine.object_store().as_ref(), &prefix_b, created).await;
    metadata.fail_confirm.store(true, Ordering::SeqCst);
    let stats = engine
        .collect_unowned_prefix_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        stats.skipped,
        "确认阶段读不到 MetaStore 应整轮跳过: {stats:?}"
    );
    assert_eq!(stats.deleted, 0);
    for prefix in [&prefix_a, &prefix_b] {
        assert!(
            !list_paths(engine.object_store().as_ref(), Some(prefix))
                .await
                .is_empty(),
            "确认失败后不得继续写墓碑或删除后续前缀: {prefix}"
        );
        let table = table_id_from_prefix(prefix);
        assert!(
            engine
                .metadata
                .get(orphan_table_key(table).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_none(),
            "确认失败后不得写入墓碑: {prefix}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn drop_cleanup_does_not_follow_symlinks_outside_prefix() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();

    let outside = tmp.0.join("outside-keep");
    fs::create_dir_all(outside.join("child")).unwrap();
    fs::write(outside.join("child").join("keep.txt"), b"keep").unwrap();
    let link = tmp.0.join(prefix.trim_end_matches('/')).join("link-out");
    std::os::unix::fs::symlink(&outside, &link).unwrap();

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        outside.join("child").join("keep.txt").is_file(),
        "空目录清理不得跟随符号链接并改动前缀外目录"
    );
    assert!(outside.join("child").is_dir());
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_cleanup_does_not_follow_database_dir_symlink() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();

    let table_dir = tmp.0.join(prefix.trim_end_matches('/'));
    let db_dir = table_dir.parent().expect("table prefix has a database dir");
    let outside = tmp.0.join("outside-db");
    fs::rename(db_dir, &outside).unwrap();
    std::os::unix::fs::symlink(&outside, db_dir).unwrap();
    fs::write(outside.join("keep.txt"), b"keep").unwrap();

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        outside.join("keep.txt").is_file(),
        "库目录本身为符号链接时不得跟随到前缀外删除"
    );
    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    assert!(leftover.is_some(), "无法安全回收的前缀应保留 DROP 墓碑");
    drop(tmp);
}

#[tokio::test]
async fn drop_retries_tombstone_when_prefix_directory_already_gone() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();

    let table_dir = tmp.0.join(prefix.trim_end_matches('/'));
    fs::remove_dir_all(&table_dir).unwrap();

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    assert!(
        leftover.is_none(),
        "前缀目录已不存在时下一轮应补删 DROP 墓碑"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_empty_prefix_root_replaced_with_populated_dir() {
    let (tmp, engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = store.root().join(prefix.trim_end_matches('/'));
    let relocated = tmp
        .0
        .parent()
        .unwrap()
        .join(format!("ferrolap-drop-relocated-{}", std::process::id()));
    fs::create_dir_all(&relocated).unwrap();
    for entry in fs::read_dir(&table_dir).unwrap() {
        let entry = entry.unwrap();
        let dest = relocated.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            fs::rename(entry.path(), &dest).unwrap();
        }
    }
    fs::remove_dir_all(&table_dir).unwrap();
    let root = store.root().to_path_buf();
    let backup = {
        let mut path = root.clone();
        let mut file_name = root.file_name().unwrap().to_os_string();
        file_name.push(".bak");
        path.set_file_name(file_name);
        path
    };
    fs::rename(&root, &backup).unwrap();
    fs::create_dir_all(&root).unwrap();
    let new_table = root.join(prefix.trim_end_matches('/'));
    fs::create_dir_all(new_table.parent().unwrap()).unwrap();
    fs::rename(&relocated, &new_table).unwrap();

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "旧根前缀已空但路径被换成仍有对象的目录时，不得清除 DROP 墓碑"
    );
    assert!(
        !list_paths(engine.object_store().as_ref(), Some(&prefix))
            .await
            .is_empty(),
        "新根中的前缀对象应仍在"
    );
    let _ = fs::remove_dir_all(&backup);
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_does_not_delete_through_directory_symlink() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _, prefix) = first_table(&engine).await;

    let outside = tmp.0.join("outside-data");
    fs::create_dir_all(&outside).unwrap();
    let created = SystemTime::now() - Duration::from_secs(180);
    let name = format!("{}.arrow", uuid_at(created));
    let keep = outside.join(&name);
    fs::write(&keep, b"outside").unwrap();
    let link = tmp
        .0
        .join(prefix.trim_end_matches('/'))
        .join("data")
        .join("link-out");
    std::os::unix::fs::symlink(&outside, &link).unwrap();

    run_table_gc(&engine, future_now()).await;
    assert!(keep.is_file(), "按表 GC 不得跟随目录符号链接删除前缀外文件");
    let entries = engine.table_gc_metrics().entries();
    assert_eq!(entries.len(), 1, "该表应完成本轮按表 GC: {entries:?}");
    assert_eq!(
        entries[0].1.orphan_files, 0,
        "链接目标不得计入孤儿文件: {entries:?}"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_does_not_follow_dir_replaced_after_list() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let name = format!("{}.arrow", uuid_at(created));
    let orphan = format!("{prefix}data/{name}");
    put_bytes(engine.object_store().as_ref(), &orphan, b"orphan").await;
    drop(session);

    let data_dir = tmp.0.join(prefix.trim_end_matches('/')).join("data");
    let outside = tmp.0.join("outside-replaced-data");
    let _guard = install_after_list_swap(data_dir, outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_symlink);

    run_table_gc(&engine, SystemTime::now()).await;
    let victim = outside.join(&name);
    assert!(
        victim.is_file(),
        "按表 GC 列举后若目录被换成符号链接，删除不得进入链接目标"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_does_not_delete_when_data_dir_replaced_with_real_dir_after_list() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let name = format!("{}.arrow", uuid_at(created));
    put_bytes(
        engine.object_store().as_ref(),
        &format!("{prefix}data/{name}"),
        b"orphan",
    )
    .await;
    drop(session);

    let data_dir = tmp.0.join(prefix.trim_end_matches('/')).join("data");
    let outside = tmp.0.join("outside-replaced-real-data");
    let backup = {
        let mut path = data_dir.clone();
        let mut file_name = data_dir.file_name().unwrap().to_os_string();
        file_name.push(".bak");
        path.set_file_name(file_name);
        path
    };
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_real_dir);

    run_table_gc(&engine, SystemTime::now()).await;
    assert!(
        backup.join(&name).is_file(),
        "列举后 data/ 被换成真实目录时，不得删除原目录中的对象"
    );
    assert!(
        data_dir.join(&name).is_file(),
        "列举后 data/ 被换成真实目录时，也不得删除新目录中的同名对象"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_skips_when_store_root_replaced_with_real_dir_after_list() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let name = format!("{}.arrow", uuid_at(created));
    let orphan = format!("{prefix}data/{name}");
    put_bytes(engine.object_store().as_ref(), &orphan, b"orphan").await;
    drop(session);

    let root = store.root().to_path_buf();
    let outside = tmp
        .0
        .parent()
        .unwrap()
        .join(format!("ferrolap-root-swap-{}", std::process::id()));
    let backup = {
        let mut path = root.clone();
        let mut file_name = root.file_name().unwrap().to_os_string();
        file_name.push(".bak");
        path.set_file_name(file_name);
        path
    };
    let original_orphan = backup
        .join(prefix.trim_end_matches('/'))
        .join("data")
        .join(&name);
    let decoy = root
        .join(prefix.trim_end_matches('/'))
        .join("data")
        .join(&name);
    let _guard = install_after_list_swap(root, outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_real_dir);

    run_table_gc(&engine, SystemTime::now()).await;
    assert!(
        original_orphan.is_file(),
        "根目录被换成另一个真实目录后，不得按新树列举、按旧句柄删除原对象"
    );
    assert!(decoy.is_file(), "替换后的新真实目录中的诱饵文件应仍在");
    let _ = fs::remove_dir_all(&backup);
    let _ = fs::remove_dir_all(&outside);
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_stops_deletes_when_store_root_replaced_after_first_delete() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let names = [
        format!("{}.arrow", uuid_at(created)),
        format!("{}.arrow", uuid_at(created - Duration::from_secs(1))),
    ];
    for name in &names {
        put_bytes(
            engine.object_store().as_ref(),
            &format!("{prefix}data/{name}"),
            b"orphan",
        )
        .await;
    }
    drop(session);

    let root = store.root().to_path_buf();
    let outside = tmp
        .0
        .parent()
        .unwrap()
        .join(format!("ferrolap-root-swap-del-{}", std::process::id()));
    let backup = {
        let mut path = root.clone();
        let mut file_name = root.file_name().unwrap().to_os_string();
        file_name.push(".bak");
        path.set_file_name(file_name);
        path
    };
    let relative = |name: &str, base: &std::path::PathBuf| {
        base.join(prefix.trim_end_matches('/'))
            .join("data")
            .join(name)
    };
    let _guard = install_after_list_swap(root.clone(), outside.clone());
    engine.after_gc_delete = Some(replace_listed_dir_with_real_dir);

    run_table_gc(&engine, SystemTime::now()).await;
    if local_s4_deletes_objects() {
        let backup_left = names
            .iter()
            .filter(|name| relative(name, &backup).is_file())
            .count();
        let decoy_left = names
            .iter()
            .filter(|name| relative(name, &root).is_file())
            .count();
        assert!(
            backup.is_dir(),
            "第一次删除让出后应已执行换根，旧根应被改名为备份目录"
        );
        assert_eq!(
            backup_left, 1,
            "第一次删除让出后换根，旧句柄上应恰好留下一份未删孤儿: backup={backup_left}"
        );
        assert_eq!(
            decoy_left, 1,
            "第一次删除让出后换根，后续删除不得进入新真实目录: decoy={decoy_left}"
        );
    } else if backup.is_dir() {
        let backup_left = names
            .iter()
            .filter(|name| relative(name, &backup).is_file())
            .count();
        let decoy_left = names
            .iter()
            .filter(|name| relative(name, &root).is_file())
            .count();
        assert_eq!(
            backup_left, 2,
            "无法本地清扫的平台换根后，旧根上的两份孤儿都应仍在: backup={backup_left}"
        );
        assert_eq!(
            decoy_left, 2,
            "无法本地清扫的平台不得删除新目录中的诱饵: decoy={decoy_left}"
        );
    } else {
        for name in &names {
            assert!(
                relative(name, &root).is_file(),
                "无法本地清扫的平台不得删除原孤儿: {name}"
            );
        }
    }
    let _ = fs::remove_dir_all(&backup);
    let _ = fs::remove_dir_all(&outside);
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_stops_later_deletes_when_snapshot_dir_replaced_after_list() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let snapshot_name = format!("{}.json", uuid_at(created));
    let data_name = format!("{}.arrow", uuid_at(created - Duration::from_secs(1)));
    put_bytes(
        engine.object_store().as_ref(),
        &format!("{prefix}snapshot/{snapshot_name}"),
        b"expired-snapshot",
    )
    .await;
    put_bytes(
        engine.object_store().as_ref(),
        &format!("{prefix}data/{data_name}"),
        b"orphan",
    )
    .await;
    drop(session);

    let snapshot_dir = store
        .root()
        .join(prefix.trim_end_matches('/'))
        .join("snapshot");
    let data_path = store
        .root()
        .join(prefix.trim_end_matches('/'))
        .join("data")
        .join(&data_name);
    let outside = tmp.0.join("outside-replaced-table-snapshot");
    let _guard = install_after_list_swap(snapshot_dir.clone(), outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_real_dir);

    run_table_gc(&engine, SystemTime::now()).await;
    assert!(
        snapshot_dir.join(&snapshot_name).is_file(),
        "列举后 snapshot/ 被替换时，不得删除新目录中的对象"
    );
    assert!(
        data_path.is_file(),
        "snapshot/ 被替换后，同一前缀下排在后面的待删数据对象也必须保留"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn table_gc_does_not_delete_when_data_dir_replaced_after_list_before_parent_capture() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, _table, prefix) = first_table(&engine).await;
    let created = SystemTime::now() - Duration::from_secs(120);
    let name = format!("{}.arrow", uuid_at(created));
    put_bytes(
        engine.object_store().as_ref(),
        &format!("{prefix}data/{name}"),
        b"orphan",
    )
    .await;
    drop(session);

    let data_dir = store.root().join(prefix.trim_end_matches('/')).join("data");
    let outside = tmp.0.join("outside-replaced-after-list-before-parents");
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_listed_objects = Some(replace_listed_dir_with_real_dir);

    run_table_gc(&engine, SystemTime::now()).await;
    assert!(
        data_dir.join(&name).is_file(),
        "列举后、首次身份采集前替换 data/ 时，不得删除新目录中的同名对象"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_cleanup_does_not_follow_dir_replaced_after_list() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();

    drop(session);

    let table_dir = tmp.0.join(prefix.trim_end_matches('/'));
    let outside = tmp.0.join("outside-replaced-drop");
    let _guard = install_after_list_swap(table_dir, outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_symlink);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    assert!(
        leftover.is_some(),
        "列举后目录被替换时不得清空前缀外目标，并应保留 DROP 墓碑"
    );
    let mut found = false;
    fn assert_decoys(path: &Path, found: &mut bool) {
        if path.is_file() {
            *found = true;
            assert_eq!(
                fs::read(path).unwrap(),
                b"decoy-outside",
                "DROP 删除不得改动列举后替换目录所指向的外部文件: {}",
                path.display()
            );
        } else if path.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                assert_decoys(&entry.unwrap().path(), found);
            }
        }
    }
    if local_s4_deletes_objects() {
        assert_decoys(&outside, &mut found);
        assert!(found, "替换后的外部目录应含有诱饵文件");
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_cleanup_does_not_delete_when_data_dir_replaced_with_real_dir_after_list() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_dir = tmp.0.join(prefix.trim_end_matches('/')).join("data");
    let staging_name = "planted.arrow#1";
    let staging_path = data_dir.join(staging_name);
    fs::write(&staging_path, b"expired-staging").unwrap();
    let staging_file = fs::File::options().write(true).open(&staging_path).unwrap();
    staging_file
        .set_modified(SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
    drop(staging_file);
    let outside = tmp.0.join("outside-replaced-drop-real-data");
    let backup = {
        let mut path = data_dir.clone();
        let mut file_name = data_dir.file_name().unwrap().to_os_string();
        file_name.push(".bak");
        path.set_file_name(file_name);
        path
    };
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "列举后 data/ 被换成真实目录时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(backup.is_dir(), "列举后应已把原 data/ 改名为备份目录");
        assert!(
            fs::read_dir(&backup).unwrap().next().is_some(),
            "原 data/ 中的对象不得被删除"
        );
        assert!(
            data_dir.join(staging_name).is_file(),
            "列举后 data/ 被替换时，不得删除新目录中过期的 #<n> 暂存文件"
        );
        assert!(
            fs::read_dir(&data_dir).unwrap().next().is_some(),
            "新 data/ 中的同名对象也不得被删除"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_data_dir_replaced_after_published_deletes() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_dir = tmp.0.join(prefix.trim_end_matches('/')).join("data");
    fs::write(data_dir.join("planted.arrow#1"), b"expired-staging").unwrap();
    let outside = tmp.0.join("outside-replaced-after-published");
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_published = Some(replace_listed_dir_with_aged_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "已发布对象删完后 data/ 被替换时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            data_dir.join("planted.arrow#1").is_file(),
            "替换后新 data/ 中过期的 #<n> 暂存不得被删除"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_data_dir_replaced_after_staging_ready() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_dir = store.root().join(prefix.trim_end_matches('/')).join("data");
    fs::write(data_dir.join("planted.arrow#1"), b"expired-staging").unwrap();
    let outside = tmp.0.join("outside-replaced-after-staging-ready");
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_staging = Some(replace_listed_dir_with_aged_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "首次身份复核之后 data/ 被替换时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            data_dir.join("planted.arrow#1").is_file(),
            "首次身份复核之后换入的过期 #<n> 暂存不得被删除"
        );
    }
    drop(tmp);
}

#[tokio::test]
async fn drop_reclaims_prefix_when_only_expired_staging_remains_in_data() {
    let (tmp, engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_dir = store.root().join(prefix.trim_end_matches('/')).join("data");
    if data_dir.is_dir() {
        for entry in fs::read_dir(&data_dir).unwrap() {
            let path = entry.unwrap().path();
            if !path.is_file() {
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy();
            if !is_unpublished_staging_name(&name) {
                fs::remove_file(&path).unwrap();
            }
        }
    } else {
        fs::create_dir_all(&data_dir).unwrap();
    }
    let staging_path = data_dir.join("planted.arrow#1");
    fs::write(&staging_path, b"expired-staging").unwrap();
    let staging_file = fs::File::options().write(true).open(&staging_path).unwrap();
    staging_file
        .set_modified(SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
    drop(staging_file);

    let metrics_before = engine.staging_gc_metrics();
    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    if local_s4_deletes_objects() {
        assert!(
            !staging_path.is_file(),
            "data/ 仅剩符合条件的过期暂存时，同一轮 DROP 应删掉该文件"
        );
        assert!(
            leftover.is_none(),
            "同一轮清掉仅剩的过期暂存后应撤掉 DROP 墓碑"
        );
    } else {
        assert!(
            staging_path.is_file(),
            "无清扫能力的平台不得删除本地暂存文件"
        );
        assert!(leftover.is_some(), "无清扫能力的平台应保留 DROP 墓碑");
    }
    // #102：前缀回收清掉到期 #<n> 暂存，但不走 collect_and_record_staging_gc，
    // 不得计入 StagingGcMetrics 轮次（scanned/deleted/last_run/skipped）。
    assert_eq!(
        engine.staging_gc_metrics(),
        metrics_before,
        "DROP 前缀回收清理 #<n> 不得计入 staging 轮次指标"
    );
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_data_dir_replaced_between_identity_captures() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_dir = store.root().join(prefix.trim_end_matches('/')).join("data");
    let staging_path = data_dir.join("planted.arrow#1");
    fs::write(&staging_path, b"expired-staging").unwrap();
    let staging_file = fs::File::options().write(true).open(&staging_path).unwrap();
    staging_file
        .set_modified(SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
    drop(staging_file);
    let published: Vec<_> = fs::read_dir(&data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| {
            name.to_str()
                .is_some_and(|name| !is_unpublished_staging_name(name))
        })
        .collect();
    let outside = tmp.0.join("outside-replaced-between-identity-captures");
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_listed_parents = Some(replace_listed_dir_with_aged_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "两批身份采集之间替换 data/ 时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            staging_path.is_file(),
            "两批身份采集之间换入的过期暂存不得被删除"
        );
        assert!(
            !published.is_empty(),
            "替换前 data/ 中应有已发布对象，以便两批身份重叠"
        );
        for name in &published {
            assert!(
                data_dir.join(name).is_file(),
                "两批身份采集之间换入的已发布对象不得被删除: {}",
                name.to_string_lossy()
            );
        }
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_data_dir_replaced_after_list_before_parent_capture() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_dir = store.root().join(prefix.trim_end_matches('/')).join("data");
    let published: Vec<_> = fs::read_dir(&data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| {
            name.to_str()
                .is_some_and(|name| !is_unpublished_staging_name(name))
        })
        .collect();
    let outside = tmp
        .0
        .join("outside-replaced-after-list-before-drop-parents");
    let _guard = install_after_list_swap(data_dir.clone(), outside.clone());
    engine.after_gc_listed_objects = Some(replace_listed_dir_with_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "列举后、首次身份采集前替换 data/ 时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(!published.is_empty(), "替换前 data/ 中应有已发布对象");
        for name in &published {
            assert!(
                data_dir.join(name).is_file(),
                "列举后、首次身份采集前换入的同名对象不得被删除: {}",
                name.to_string_lossy()
            );
        }
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_empty_prefix_replaced_during_leftover_list() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = store.root().join(prefix.trim_end_matches('/'));
    let outside = tmp.0.join("outside-replaced-empty-during-leftover");
    let _guard = install_after_list_swap(table_dir.clone(), outside.clone());
    engine.before_gc_leftover_list = Some(replace_listed_dir_with_empty_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "最终列举期间换入空前缀时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            table_dir.is_dir(),
            "最终列举期间换入的空目录不得被收尾清理删掉"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_empty_subdir_replaced_during_leftover_list() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = store.root().join(prefix.trim_end_matches('/'));
    let empty_subdir = table_dir.join("keep_empty");
    fs::create_dir_all(&empty_subdir).unwrap();
    let outside = tmp.0.join("outside-replaced-empty-subdir-during-leftover");
    let _guard = install_after_list_swap(empty_subdir.clone(), outside.clone());
    engine.before_gc_leftover_list = Some(replace_listed_dir_with_empty_real_dir);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "最终列举期间换入空子目录时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            empty_subdir.is_dir(),
            "最终列举期间换入的空子目录不得被收尾清理删掉"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_empty_prefix_planted_after_empty_dir_removal() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = store.root().join(prefix.trim_end_matches('/'));
    let outside = tmp.0.join("outside-planted-empty-after-rmdir");
    let _swap = install_after_list_swap(table_dir.clone(), outside.clone());
    engine.after_gc_remove_empty_dirs = Some(plant_empty_dir_when_target_missing);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "旧前缀删除后换入空目录时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            EMPTY_DIR_HOOK_FIRED.load(Ordering::SeqCst),
            "旧前缀删除后的换入钩子必须触发"
        );
        assert!(
            table_dir.is_dir(),
            "旧前缀删除后换入的空目录不得被当成已清空而忽略"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_prefix_missing_at_empty_dir_sweep_entry() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = store.root().join(prefix.trim_end_matches('/'));
    let outside = tmp.0.join("outside-missing-at-empty-sweep-entry");
    let _swap = install_after_list_swap(table_dir.clone(), outside.clone());
    engine.before_gc_remove_empty_dirs = Some(relocate_listed_dir);
    engine.after_gc_remove_empty_dirs = Some(plant_empty_dir_when_target_missing);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "空目录回收入口已见前缀缺失后换入空目录时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            RELOCATE_HOOK_FIRED.load(Ordering::SeqCst),
            "入口缺失分支的移走钩子必须触发"
        );
        assert!(
            EMPTY_DIR_HOOK_FIRED.load(Ordering::SeqCst),
            "入口缺失分支的换入钩子必须触发"
        );
        assert!(
            table_dir.is_dir(),
            "入口已见缺失后换入的空目录不得被当成已清空而忽略"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_keeps_tombstone_when_prefix_replaced_during_residual_check() {
    let (tmp, mut engine, store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = store.root().join(prefix.trim_end_matches('/'));
    let outside = tmp.0.join("outside-residual-prefix");
    let _swap = install_after_list_swap(table_dir.clone(), outside.clone());
    engine.after_gc_open_prefix_for_residual =
        Some(replace_listed_dir_with_populated_real_dir_and_record);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    assert!(
        engine
            .metadata
            .get(drop_table_key(table).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_some(),
        "最终残留检查中前缀被换成有对象的目录时必须保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(
            RESIDUAL_HOOK_FIRED.load(Ordering::SeqCst),
            "残留检查换入钩子必须在目标回收中触发"
        );
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_cleanup_keeps_tombstone_when_empty_prefix_replaced_after_list() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = tmp.0.join(prefix.trim_end_matches('/'));
    fs::remove_dir_all(&table_dir).unwrap();
    fs::create_dir_all(&table_dir).unwrap();
    let outside = tmp.0.join("outside-empty-replaced");
    fs::create_dir_all(&outside).unwrap();
    let _guard = install_after_list_swap(table_dir, outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_symlink);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    assert!(
        leftover.is_some(),
        "空前缀列举后被换成指向空目录的链接时，应保留 DROP 墓碑"
    );
    if local_s4_deletes_objects() {
        assert!(outside.is_dir(), "空目录清理不得进入列举后替换的链接目标");
    }
    drop(tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn drop_cleanup_keeps_tombstone_when_empty_subdir_replaced_after_list() {
    let (tmp, mut engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let table_dir = tmp.0.join(prefix.trim_end_matches('/'));
    let empty_subdir = table_dir.join("empty-hold");
    fs::create_dir_all(&empty_subdir).unwrap();
    let outside = tmp.0.join("outside-empty-subdir");
    fs::create_dir_all(&outside).unwrap();
    let _guard = install_after_list_swap(empty_subdir, outside.clone());
    engine.after_gc_list = Some(replace_listed_dir_with_symlink);

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();
    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    assert!(
        leftover.is_some(),
        "列举后把空子目录换成链接时，前缀未清空应保留 DROP 墓碑"
    );
    assert!(
        outside.is_dir(),
        "空目录清理不得进入列举后替换的子目录链接目标"
    );
    drop(tmp);
}

#[tokio::test]
async fn drop_stops_dependent_deletes_when_snapshot_delete_fails() {
    let (tmp, engine, _store) = engine_with_local();
    let session = prepare(&engine).await;
    insert_row(&session, 1).await;
    let (_, table, prefix) = first_table(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let raw = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let marker = decode_table_drop(&raw).unwrap();
    engine
        .metadata
        .write_batch(vec![MetaOp::Put {
            key: drop_table_key(table),
            value: Bytes::from(
                encode_table_drop(&TableDropMarker::new(
                    marker.db_id,
                    1,
                    marker.storage_prefix.clone(),
                ))
                .unwrap(),
            ),
        }])
        .await
        .unwrap();
    drop(session);

    let data_before = list_paths(engine.object_store().as_ref(), Some(&prefix))
        .await
        .into_iter()
        .filter(|path| path.contains("/data/"))
        .collect::<Vec<_>>();
    assert!(!data_before.is_empty(), "测试前置：表前缀下应有数据文件");
    let mut engine = engine;
    SNAPSHOT_DELETE_HOOK_HIT.store(false, Ordering::SeqCst);
    engine.gc_fail_delete = Some(|path| {
        let hit = path.contains("/snapshot/");
        if hit {
            SNAPSHOT_DELETE_HOOK_HIT.store(true, Ordering::SeqCst);
        }
        hit
    });

    engine
        .collect_drop_gc_at(SystemTime::now(), RETENTION, GRACE, MARGIN)
        .await
        .unwrap();

    let leftover = engine
        .metadata
        .get(drop_table_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap();
    if local_s4_deletes_objects() {
        assert!(
            SNAPSHOT_DELETE_HOOK_HIT.load(Ordering::SeqCst),
            "Snapshot 删除失败注入钩子必须实际命中"
        );
    }
    assert!(leftover.is_some(), "Snapshot 删除失败时应保留 DROP 墓碑");
    let data_after = list_paths(engine.object_store().as_ref(), Some(&prefix))
        .await
        .into_iter()
        .filter(|path| path.contains("/data/"))
        .collect::<Vec<_>>();
    assert_eq!(
        data_after, data_before,
        "Snapshot 删除失败后不得继续删除数据文件: before={data_before:?} after={data_after:?}"
    );
    let snapshots = list_paths(engine.object_store().as_ref(), Some(&prefix))
        .await
        .into_iter()
        .filter(|path| path.contains("/snapshot/"))
        .collect::<Vec<_>>();
    assert!(
        !snapshots.is_empty(),
        "Snapshot 删除失败后快照文件应仍在，以便重试"
    );
    drop(tmp);
}
