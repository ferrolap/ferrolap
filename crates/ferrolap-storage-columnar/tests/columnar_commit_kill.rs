//! 提交第 1–6 步与 redb 事务提交中的进程级 SIGKILL 再重启（M4-D01 / M4-01）。

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::{
    BeginTxn, ColumnMeta, CommitExtras, MetaOp, MetaStore, MetaTxnManager, MetaWrite, TxnKind,
    TxnManager, TxnOwner, TxnState, table_key,
};
use ferrolap_common::{ColumnId, DbId, TableId, TxnId, Version};
use ferrolap_meta_local::{RedbMetaStore, set_write_in_flight_hook};
use ferrolap_storage_api::{
    CommitHooks, CommitOutcome, Committer, DurableLocalFileSystem, GcContext, MemCommitter,
    PendingCommit, ScanRequest, SnapshotPinRegistry, TableFormat, TableHandle, TableHead,
    WriteOptions, WriteSource, collect_table_gc, decode_table_head, initial_head_extras,
    prefix_from_snapshot_path,
};
use ferrolap_storage_columnar::{ColumnarFormat, FaultPoint};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

const TABLE: u64 = 3;
const DB: DbId = DbId(8);
const NEW_LABEL: &str = "killed-insert";

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m4-d01-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn table_meta() -> ferrolap_catalog::TableMeta {
    ferrolap_catalog::TableMeta::duplicate_column(
        TableId(TABLE),
        DB,
        "t",
        vec![ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: false,
            comment: None,
        }],
    )
}

fn batch(values: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
}

fn write_opts(schema_version: u32) -> WriteOptions {
    WriteOptions {
        expected_schema_version: schema_version,
        source: WriteSource::Insert,
        memory_quota: None,
        deadline: None,
    }
}

async fn publish_head(meta: &dyn MetaStore, table: TableId, head: &TableHead) {
    let extras = initial_head_extras(table, head).unwrap();
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        ops.push(match write {
            MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    meta.write_batch(ops).await.unwrap();
}

async fn current_head(meta: &dyn MetaStore, table: TableId) -> TableHead {
    let raw = meta
        .get(
            ferrolap_catalog::table_head_key(table).as_slice(),
            ferrolap_catalog::ReadOptions::default(),
        )
        .await
        .unwrap()
        .expect("table head");
    decode_table_head(&raw).unwrap()
}

async fn finish_write(
    handle: &dyn TableHandle,
    txn: u64,
    schema_version: u32,
    rows: &[i64],
) -> PendingCommit {
    let mut writer = handle
        .writer(TxnId(txn), write_opts(schema_version))
        .await
        .unwrap();
    writer.write(batch(rows)).await.unwrap();
    writer.finish().await.unwrap()
}

async fn scan_rows(handle: &dyn TableHandle, head: &TableHead) -> Vec<i64> {
    let snapshot = handle.load_snapshot(head).await.unwrap();
    let reader = handle.reader(snapshot).unwrap();
    let batches: Vec<_> = reader
        .scan(ScanRequest {
            projection: None,
            predicates: Vec::new(),
            limit: None,
            buckets: None,
            target_partitions: 1,
        })
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    values.sort_unstable();
    values
}

fn txn_manager(meta: Arc<dyn MetaStore>) -> MetaTxnManager<dyn MetaStore> {
    MetaTxnManager::new(
        meta,
        TxnOwner {
            node_id: 1,
            incarnation: 1,
        },
        Arc::new(|| {
            let elapsed = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        }),
        Duration::from_secs(60),
    )
}

fn hang_hook(handshake: PathBuf) -> Arc<dyn Fn() + Send + Sync> {
    Arc::new(move || {
        let _ = std::fs::write(&handshake, b"1");
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    })
}

fn parse_point(name: &str) -> Option<FaultPoint> {
    Some(match name {
        "AfterDataFile" => FaultPoint::AfterDataFile,
        "AfterManifest" => FaultPoint::AfterManifest,
        "AfterSnapshot" => FaultPoint::AfterSnapshot,
        "BeforeMetaBatch" => FaultPoint::BeforeMetaBatch,
        "AfterMetaBatch" => FaultPoint::AfterMetaBatch,
        "OnConflictRetry" => FaultPoint::OnConflictRetry,
        "BeforePublish" => FaultPoint::BeforePublish,
        _ => return None,
    })
}

struct CompetingCommit {
    remaining: AtomicU32,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    table: TableId,
    pending: Mutex<Option<PendingCommit>>,
}

#[async_trait]
impl CommitHooks for CompetingCommit {
    async fn before_meta_batch(&self) -> ferrolap_common::Result<()> {
        if self.remaining.fetch_sub(1, Ordering::SeqCst) != 1 {
            return Ok(());
        }
        let pending = self
            .pending
            .lock()
            .expect("competing pending")
            .take()
            .expect("competing pending already consumed");
        let committer = MemCommitter::new(Arc::clone(&self.meta), Arc::clone(&self.store));
        match committer
            .commit(self.table, pending, CommitExtras::default())
            .await
            .unwrap()
        {
            CommitOutcome::Committed(_) => Ok(()),
            other => panic!("competitor must commit, got {other:?}"),
        }
    }
}

async fn commit_with_label(
    format: &ColumnarFormat,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    table: &ferrolap_catalog::TableMeta,
    txn: u64,
    rows: &[i64],
    label: &str,
) {
    let txns = txn_manager(Arc::clone(&meta));
    let handle = txns
        .begin(BeginTxn {
            db: DB,
            tables: vec![table.id],
            kind: TxnKind::Insert,
            label: Some(label.to_owned()),
            timeout: Duration::from_secs(30),
            ext: bytes::Bytes::new(),
        })
        .await
        .unwrap();
    let extras = txns.commit_extras(&handle);
    let table_handle = format.open(table, Arc::clone(&store)).unwrap();
    let pending = finish_write(table_handle.as_ref(), txn, table.schema_version, rows).await;
    match format
        .committer(store)
        .unwrap()
        .commit(table.id, pending, extras)
        .await
        .unwrap()
    {
        CommitOutcome::Committed(_) => {}
        other => panic!("expected committed, got {other:?}"),
    }
}

fn maybe_run_kill_helper() {
    let Ok(root) = std::env::var("FERROLAP_M4_D01_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let handshake = root.join("HANG");
    let ready = root.join("READY");
    let point = std::env::var("FERROLAP_M4_D01_POINT").expect("kill point");
    let objects = root.join("objects");
    let meta_path = root.join("meta.redb");
    std::fs::create_dir_all(&objects).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let meta = Arc::new(RedbMetaStore::open(&meta_path).unwrap());
        let store = Arc::new(DurableLocalFileSystem::open(&objects).unwrap());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let meta_store: Arc<dyn MetaStore> = meta.clone();
        let table = table_meta();
        let format = ColumnarFormat::new().with_meta(Arc::clone(&meta_store));
        let created = format
            .create(&table, Arc::clone(&object_store))
            .await
            .unwrap();
        publish_head(meta_store.as_ref(), table.id, &created).await;
        commit_with_label(
            &format,
            Arc::clone(&meta_store),
            Arc::clone(&object_store),
            &table,
            1,
            &[1],
            "base",
        )
        .await;
        std::fs::write(&ready, b"1").unwrap();
        let baseline = list_paths(object_store.as_ref()).await;
        std::fs::write(
            root.join("BASELINE"),
            baseline.join(
                "
",
            ),
        )
        .unwrap();

        let txns = txn_manager(Arc::clone(&meta_store));
        let label_handle = txns
            .begin(BeginTxn {
                db: DB,
                tables: vec![table.id],
                kind: TxnKind::Insert,
                label: Some(NEW_LABEL.to_owned()),
                timeout: Duration::from_secs(30),
                ext: bytes::Bytes::new(),
            })
            .await
            .unwrap();
        let extras = txns.commit_extras(&label_handle);

        if point == "RedbCommit" {
            set_write_in_flight_hook(Some(hang_hook(handshake.clone())));
        } else if let Some(fault) = parse_point(&point) {
            format.faults().hang_once(fault, handshake.clone());
        } else {
            panic!("unknown point {point}");
        }

        if point == "OnConflictRetry" {
            let handle = format.open(&table, Arc::clone(&object_store)).unwrap();
            let competitor = finish_write(handle.as_ref(), 2, table.schema_version, &[3]).await;
            format.set_commit_overlay(Arc::new(CompetingCommit {
                remaining: AtomicU32::new(1),
                meta: Arc::clone(&meta_store),
                store: Arc::clone(&object_store),
                table: table.id,
                pending: Mutex::new(Some(competitor)),
            }));
        }

        let table_handle = format.open(&table, Arc::clone(&object_store)).unwrap();
        let pending = finish_write(table_handle.as_ref(), 3, table.schema_version, &[2]).await;
        let _ = format
            .committer(object_store)
            .unwrap()
            .commit(table.id, pending, extras)
            .await;
    });
    std::process::exit(0);
}

#[test]
fn kill_helper() {
    maybe_run_kill_helper();
}

struct KillOnDrop(Option<std::process::Child>);

impl KillOnDrop {
    fn kill_and_wait(&mut self) -> std::process::ExitStatus {
        let mut child = self.0.take().expect("child already taken");
        child.kill().expect("SIGKILL helper");
        child.wait().expect("wait helper")
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

async fn list_paths(store: &dyn ObjectStore) -> Vec<String> {
    store
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

async fn current_live_paths(store: &dyn ObjectStore, snapshot_path: &str) -> Vec<String> {
    let mut live = vec![snapshot_path.to_owned()];
    let bytes = store
        .get(&ObjectPath::from(snapshot_path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = ferrolap_storage_api::decode_snapshot(snapshot_path, &bytes).unwrap();
    for manifest in &snapshot.manifests {
        live.push(manifest.path.clone());
        let bytes = store
            .get(&ObjectPath::from(manifest.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = ferrolap_storage_api::decode_manifest(&manifest.path, &bytes).unwrap();
        for file in decoded.files {
            live.push(file.path);
        }
    }
    live.sort();
    live
}

async fn ensure_catalog_table(meta: &dyn MetaStore, table: TableId) {
    let key = table_key(table);
    if meta
        .get(key.as_slice(), ferrolap_catalog::ReadOptions::default())
        .await
        .unwrap()
        .is_none()
    {
        meta.write_batch(vec![MetaOp::Put {
            key,
            value: bytes::Bytes::from_static(b"{}"),
        }])
        .await
        .unwrap();
    }
}

async fn collect_orphans(
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    staging: &DurableLocalFileSystem,
    table: TableId,
) {
    ensure_catalog_table(meta.as_ref(), table).await;
    let txns = txn_manager(Arc::clone(&meta));
    let pins = SnapshotPinRegistry::new();
    let now = SystemTime::now() + Duration::from_secs(24 * 60 * 60 + 3600);
    let ctx = GcContext {
        objects: store.as_ref(),
        metadata: meta.as_ref(),
        transactions: &txns,
        pins: &pins,
        now,
        retention: Duration::from_secs(60),
        grace: Duration::from_secs(10),
        margin: Duration::from_secs(2),
        metrics: None,
        staging: Some(staging),
        after_list: None,
        after_listed_objects: None,
        after_listed_parents: None,
        fail_delete: None,
        after_delete: None,
        after_published: None,
        after_staging: None,
        before_leftover_list: None,
        before_remove_empty_dirs: None,
        after_remove_empty_dirs: None,
        after_open_prefix_for_residual: None,
        after_expired_snapshot_deletes: None,
        after_stale_manifest_deletes: None,
    };
    collect_table_gc(&ctx).await.unwrap();
    let head = current_head(meta.as_ref(), table).await;
    let live = current_live_paths(store.as_ref(), &head.snapshot_path).await;
    let prefix = prefix_from_snapshot_path(&head.snapshot_path).unwrap();
    let after = list_paths(store.as_ref()).await;
    for path in after {
        if !path.starts_with(&prefix) {
            continue;
        }
        assert!(
            live.contains(&path),
            "宽限期后仍留下未引用对象: {path}, live={live:?}"
        );
    }
}

async fn kill_and_restart(point: &str, allowed: &[&[i64]]) {
    maybe_run_kill_helper();
    let dir = ScratchDir::new(point);
    let child = Command::new(std::env::current_exe().unwrap())
        .env("FERROLAP_M4_D01_ROOT", dir.path())
        .env("FERROLAP_M4_D01_POINT", point)
        .args(["--exact", "kill_helper", "--nocapture"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn commit-kill helper");
    let mut child = KillOnDrop(Some(child));

    let ready = dir.path().join("READY");
    let hang = dir.path().join("HANG");
    let started = SystemTime::now();
    loop {
        if hang.is_file() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(40),
            "{point}: helper must reach the injection handshake"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(ready.is_file(), "{point}: baseline must be published first");

    let status = child.kill_and_wait();
    assert!(
        !status.success(),
        "{point}: helper must not exit successfully"
    );
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(9),
            "{point}: helper must exit from SIGKILL, got {status:?}"
        );
    }

    let objects = dir.path().join("objects");
    let meta_path = dir.path().join("meta.redb");
    let meta = Arc::new(RedbMetaStore::open(&meta_path).unwrap());
    let store = Arc::new(DurableLocalFileSystem::open(&objects).unwrap());
    let object_store: Arc<dyn ObjectStore> = store.clone();
    let meta_store: Arc<dyn MetaStore> = meta.clone();
    let table = table_meta();
    let txns = txn_manager(Arc::clone(&meta_store));
    txns.recover_on_startup().await.unwrap();
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta_store));
    let head = current_head(meta_store.as_ref(), table.id).await;
    let handle = format.open(&table, Arc::clone(&object_store)).unwrap();
    let rows = scan_rows(handle.as_ref(), &head).await;
    assert!(
        allowed.iter().any(|expect| expect == &rows.as_slice()),
        "{point}: visible rows {rows:?} must be one of {allowed:?}"
    );
    let label = txns.by_label(DB, NEW_LABEL).await.unwrap();
    let visible = rows.contains(&2);
    if visible {
        let info = label.expect("committed rows require a VISIBLE label");
        assert_eq!(info.state, TxnState::Visible);
        assert_eq!(head.version, Version(2));
    } else {
        let info = label.expect("uncommitted insert must recover to an Aborted label");
        assert_eq!(
            info.state,
            TxnState::Aborted,
            "{point}: uncommitted label must be Aborted after recovery, got {info:?}"
        );
        if point == "OnConflictRetry" {
            assert_eq!(head.version, Version(2));
        } else {
            assert_eq!(head.version, Version(1));
        }
    }
    let live = current_live_paths(object_store.as_ref(), &head.snapshot_path).await;
    let listed = list_paths(object_store.as_ref()).await;
    let baseline: Vec<String> = std::fs::read_to_string(dir.path().join("BASELINE"))
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    let killed_orphans: Vec<String> = listed
        .into_iter()
        .filter(|path| !baseline.contains(path) && !live.contains(path))
        .collect();
    if !visible {
        assert!(
            !killed_orphans.is_empty(),
            "{point}: expected unpublished objects from the interrupted transaction before GC, live={live:?}"
        );
    }
    collect_orphans(
        Arc::clone(&meta_store),
        Arc::clone(&object_store),
        &store,
        table.id,
    )
    .await;
    for path in &killed_orphans {
        let err = object_store
            .get(&ObjectPath::from(path.as_str()))
            .await
            .unwrap_err();
        assert!(
            matches!(err, object_store::Error::NotFound { .. }),
            "{point}: interrupted object {path} must be GC'd, got {err:?}"
        );
    }
    let after = current_head(meta.as_ref(), table.id).await;
    let handle = format.open(&table, store.clone()).unwrap();
    assert_eq!(scan_rows(handle.as_ref(), &after).await, rows);
    store.close();
    meta.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn kill_after_each_commit_step_then_restart() {
    kill_and_restart("AfterDataFile", &[&[1]]).await;
    kill_and_restart("AfterManifest", &[&[1]]).await;
    kill_and_restart("AfterSnapshot", &[&[1]]).await;
    kill_and_restart("BeforeMetaBatch", &[&[1]]).await;
    kill_and_restart("AfterMetaBatch", &[&[1, 2]]).await;
    kill_and_restart("BeforePublish", &[&[1, 2]]).await;
    kill_and_restart("OnConflictRetry", &[&[1, 3]]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn kill_before_redb_commit_then_restart() {
    // 钩子在 txn.commit() 调用前触发，无法注入 redb 提交过程内部。
    kill_and_restart("RedbCommit", &[&[1]]).await;
}
