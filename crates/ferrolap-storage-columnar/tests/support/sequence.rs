use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, CommitExtras, MemMetaStore, MetaCatalogStore, MetaStore,
    ReadOptions, TableMeta, TxnHandle, TxnKind, TxnManager, TxnState, table_head_key,
};
use ferrolap_common::{DbId, ErrorKind, SchedulingGroupId, TableId, TxnId, Version};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_query::{DataFusionExecutor, QueryCatalog, QueryContext};
use ferrolap_sql::{ParsedStatement, parse_statements};
use ferrolap_storage_api::{
    CommitOp, CommitOutcome, Committer, DurableLocalFileSystem, PendingCommit, SnapshotPinGuard,
    SnapshotPinRegistry, TableFormat, TableHandle, TableHead, collect_drop_gc, collect_table_gc,
    decode_table_head, initial_head_extras, prefix_from_snapshot_path,
};
use ferrolap_storage_columnar::{ColumnarFormat, FaultPoint};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use proptest::prelude::*;
use proptest::test_runner::TestRunner;
use tokio_util::sync::CancellationToken;

use super::commit_kill::{
    current_live_paths, gc_context, kill_at_handshake, list_paths, txn_manager,
};
use super::{
    SEQUENCE_SEED, ScratchDir, batch, finish_rows, scan_ids, scan_ids_at, sequence_config,
    table_meta, write_opts,
};

const KILL_ROOT: &str = "FERROLAP_M4_SEQUENCE_KILL_ROOT";
const KILL_TABLE: &str = "FERROLAP_M4_SEQUENCE_KILL_TABLE";
const KILL_VALUE: &str = "FERROLAP_M4_SEQUENCE_KILL_VALUE";
const KILL_LABEL: &str = "interrupted-write";
const COMMITTED_LABEL: &str = "committed-baseline";

#[derive(Clone, Copy, Debug)]
enum Step {
    Append(i64),
    Abort(i64),
    Truncate,
    Read,
    Drop,
    Kill(i64),
    Gc(i64),
}

pub(super) fn run(local: bool) {
    if local && cfg!(unix) {
        // 252 组用内存元数据和持久对象存储，另 4 组各执行一次真实 SIGKILL。
        // 含 kill 的整组使用 redb，前后共享同一个 meta.redb 和对象目录。
        run_cases("local", true, false, 252);
        run_cases("local + redb", true, true, 4);
    } else if local {
        run_cases("local", true, false, 256);
    } else {
        run_cases("memory", false, false, 256);
    }
}

fn run_cases(backend: &str, local: bool, kill: bool, cases: u32) {
    // 常规操作码 0 到 5 依次为追加、abort、TRUNCATE、查询、DROP、GC。
    // 每组各取一次，额外操作对六种操作等权采样，再随机打乱。含 kill 的组多加入一次操作码 6。
    // 在随机位置插入追加 / TRUNCATE / GC，保证 GC 遇到固定的历史数据文件。
    // 必经步骤把长度下限提高到 9（含 kill 时为 10），上限仍为 24（不含）。
    let mandatory = if kill { 7 } else { 6 };
    let strategy = (
        any::<i64>(),
        prop::collection::vec((0u8..6, any::<i64>()), 0..(24 - mandatory - 3)),
    )
        .prop_map(move |(value, extra)| {
            (0..mandatory as u8)
                .map(|op| (op, value))
                .chain(extra)
                .map(|(op, value)| match op {
                    0 => Step::Append(value),
                    1 => Step::Abort(value),
                    2 => Step::Truncate,
                    3 => Step::Read,
                    4 => Step::Drop,
                    5 => Step::Gc(value),
                    6 => Step::Kill(value),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>()
        })
        .prop_shuffle()
        .prop_flat_map(|steps| {
            (0..=steps.len(), any::<i64>()).prop_map(move |(at, value)| {
                let mut steps = steps.clone();
                steps.splice(
                    at..at,
                    [Step::Append(value), Step::Truncate, Step::Gc(value)],
                );
                steps
            })
        });
    let mut config = sequence_config();
    config.cases = cases;
    if kill {
        // 保留完整失败序列，避免缩减时反复启动子进程。
        config.max_shrink_iters = 0;
    }
    TestRunner::new(config)
        .run(&strategy, |steps| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let dir = local.then(|| ScratchDir::new("seq-local"));
                    let path = dir.as_ref().map(ScratchDir::path);
                    let storage = match path {
                        Some(path) => Storage::local(path, kill),
                        None => Storage::new(
                            Arc::new(MemMetaStore::default()),
                            Arc::new(object_store::memory::InMemory::new()),
                        ),
                    };
                    run_sequence(storage, path.filter(|_| kill), &steps).await;
                });
            Ok(())
        })
        .unwrap_or_else(|failure| panic!("后端 {backend}，种子 {SEQUENCE_SEED:#x}，{failure}"));
}

struct Storage {
    meta: Arc<dyn MetaStore>,
    objects: Arc<dyn ObjectStore>,
    format: ColumnarFormat,
    catalog: MetaCatalogStore<dyn MetaStore>,
    pins: Arc<SnapshotPinRegistry>,
    staging: Option<Arc<DurableLocalFileSystem>>,
}

impl Storage {
    fn new(meta: Arc<dyn MetaStore>, objects: Arc<dyn ObjectStore>) -> Self {
        Self {
            format: ColumnarFormat::new().with_meta(Arc::clone(&meta)),
            catalog: MetaCatalogStore::new(Arc::clone(&meta)),
            meta,
            objects,
            pins: Arc::default(),
            staging: None,
        }
    }

    fn local(root: &Path, redb: bool) -> Self {
        let objects = root.join("objects");
        std::fs::create_dir_all(&objects).unwrap();
        let staging = Arc::new(DurableLocalFileSystem::open(&objects).unwrap());
        let meta: Arc<dyn MetaStore> = if redb {
            Arc::new(RedbMetaStore::open(root.join("meta.redb")).unwrap())
        } else {
            Arc::new(MemMetaStore::default())
        };
        let mut storage = Self::new(meta, staging.clone());
        storage.staging = Some(staging);
        storage
    }

    async fn create(&self, db: DbId, name: &str) -> TableMeta {
        let id = self.catalog.allocate_table_id().await.unwrap();
        let mut table = table_meta(id.0);
        table.db_id = db;
        table.name = name.to_owned();
        let head = self
            .format
            .create(&table, Arc::clone(&self.objects))
            .await
            .unwrap();
        self.catalog
            .create_table(db, table.clone(), initial_head_extras(id, &head).unwrap())
            .await
            .unwrap();
        table
    }

    fn open(&self, table: &TableMeta) -> Arc<dyn TableHandle> {
        self.format.open(table, Arc::clone(&self.objects)).unwrap()
    }

    async fn head(&self, table: &TableMeta) -> TableHead {
        let raw = self
            .meta
            .get(table_head_key(table.id).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .unwrap();
        decode_table_head(&raw).unwrap()
    }

    async fn check_rows(&self, table: &TableMeta, expected: &[i64]) {
        assert_eq!(
            scan_ids(self.open(table).as_ref(), self.meta.as_ref(), table.id).await,
            expected
        );
    }

    async fn commit(&self, table: &TableMeta, pending: PendingCommit) -> Version {
        match self
            .format
            .committer(Arc::clone(&self.objects))
            .unwrap()
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap()
        {
            CommitOutcome::Committed(result) => result.version,
            other => panic!("预期提交成功，实际 {other:?}"),
        }
    }

    async fn prepare(&self, table: &TableMeta, txn: u64, rows: &[i64]) -> PendingCommit {
        finish_rows(self.open(table).as_ref(), txn, table.schema_version, rows).await
    }

    async fn drop_table(&self, table: &TableMeta, txn: u64) -> String {
        let prefix = prefix_from_snapshot_path(&self.head(table).await.snapshot_path).unwrap();
        let handle = self.open(table);
        let pending = self.prepare(table, txn, &[0]).await;
        self.catalog
            .drop_table(table.db_id, table.id, &prefix)
            .await
            .unwrap();
        assert!(
            self.meta
                .get(table_head_key(table.id).as_slice(), ReadOptions::default())
                .await
                .unwrap()
                .is_none()
        );
        let Err(err) = handle
            .writer(TxnId(txn), write_opts(table.schema_version))
            .await
        else {
            panic!("DROP 后旧句柄仍可打开 writer");
        };
        assert_eq!(err.kind(), &ErrorKind::TableNotFound);
        let err = self
            .format
            .committer(Arc::clone(&self.objects))
            .unwrap()
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::TableNotFound);

        let ParsedStatement::Sql(statement) =
            parse_statements("SELECT id FROM t").unwrap().remove(0)
        else {
            unreachable!();
        };
        let result = DataFusionExecutor::new()
            .execute_sql(
                *statement,
                QueryContext {
                    query_id: 1,
                    group: SchedulingGroupId::Default,
                    memory_limit: None,
                    memory_limit_percent: None,
                    deadline: None,
                    cancel: CancellationToken::new(),
                    snapshots: Arc::default(),
                },
                Some("db"),
                QueryCatalog {
                    catalog: &self.catalog,
                    metadata: self.meta.as_ref(),
                    format: &self.format,
                    objects: Arc::clone(&self.objects),
                    parquet_scan: None,
                    snapshot_pins: Some(Arc::clone(&self.pins)),
                },
            )
            .await;
        let Err(err) = result else {
            panic!("DROP 后同名查询仍成功");
        };
        assert_eq!(err.kind(), &ErrorKind::TableNotFound);
        assert!(
            list_paths(self.objects.as_ref())
                .await
                .iter()
                .any(|path| path.starts_with(&prefix))
        );
        prefix
    }

    async fn gc(&self, dropped: &mut Vec<String>) {
        let txns = txn_manager(Arc::clone(&self.meta));
        let ctx = gc_context(
            self.objects.as_ref(),
            self.meta.as_ref(),
            &txns,
            &self.pins,
            self.staging.as_deref(),
        );
        let tables = collect_table_gc(&ctx).await.unwrap();
        assert_eq!(tables.tables_skipped, 0, "{tables:?}");
        assert_eq!(tables.delete_failures, 0, "{tables:?}");
        let drops = collect_drop_gc(&ctx).await.unwrap();
        assert_eq!(drops.completed, dropped.len(), "{drops:?}");
        let remaining = list_paths(self.objects.as_ref()).await;
        for prefix in dropped.drain(..) {
            assert!(
                !remaining.iter().any(|path| path.starts_with(&prefix)),
                "DROP 前缀仍有对象：{prefix}"
            );
        }
    }

    async fn assert_present(&self, paths: &[String]) {
        for path in paths {
            self.objects
                .head(&ObjectPath::from(path.as_str()))
                .await
                .unwrap_or_else(|err| panic!("GC 删除了受保护对象 {path}：{err}"));
        }
    }
}

async fn begin_write(storage: &Storage, table: &TableMeta, label: Option<&str>) -> TxnHandle {
    txn_manager(Arc::clone(&storage.meta))
        .begin(BeginTxn {
            db: table.db_id,
            tables: vec![table.id],
            kind: TxnKind::Insert,
            label: label.map(str::to_owned),
            timeout: Duration::from_secs(60),
            ext: Bytes::new(),
        })
        .await
        .unwrap()
}

fn absent_value(mut value: i64, expected: &[i64]) -> i64 {
    while expected.contains(&value) {
        value = value.wrapping_add(1);
    }
    value
}

async fn check_label(
    storage: &Storage,
    table: &TableMeta,
    label: &str,
    txn: TxnId,
    marker: i64,
    state: TxnState,
) {
    let info = txn_manager(Arc::clone(&storage.meta))
        .by_label(table.db_id, label)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.txn_id, txn, "label {label}");
    assert_eq!(info.db_id, table.db_id, "label {label}");
    assert_eq!(info.tables, [table.id], "label {label}");
    assert_eq!(info.label.as_deref(), Some(label));
    let rows = scan_ids(
        storage.open(table).as_ref(),
        storage.meta.as_ref(),
        table.id,
    )
    .await;
    assert_eq!(
        rows.contains(&marker),
        info.state == TxnState::Visible,
        "label {label}"
    );
    assert_eq!(info.state, state, "label {label}");
}

async fn new_paths(storage: &Storage, before: &[String]) -> Vec<String> {
    let new: Vec<_> = list_paths(storage.objects.as_ref())
        .await
        .into_iter()
        .filter(|path| !before.contains(path))
        .collect();
    assert!(
        new.iter().any(|path| path.contains("/data/")),
        "未写出暂存数据：{new:?}"
    );
    assert!(
        new.iter().any(|path| path.contains("/manifest/")),
        "未写出暂存 Manifest：{new:?}"
    );
    new
}

async fn assert_removed(storage: &Storage, paths: &[String]) {
    for path in paths {
        let err = storage
            .objects
            .head(&ObjectPath::from(path.as_str()))
            .await
            .unwrap_err();
        assert!(
            matches!(err, object_store::Error::NotFound { .. }),
            "预期回收 {path}，实际 {err}"
        );
    }
}

async fn restart_after_kill(
    storage: Storage,
    root: &Path,
    table: &TableMeta,
    value: i64,
) -> (Storage, TxnId) {
    // redb 只允许一个进程打开，父进程释放句柄后由子进程写入到提交钩子。
    drop(storage);
    kill_at_handshake(
        root,
        "sequence_kill_helper",
        "BeforeMetaBatch",
        &[
            (KILL_ROOT, root.as_os_str()),
            (KILL_TABLE, table.id.0.to_string().as_ref()),
            (KILL_VALUE, value.to_string().as_ref()),
        ],
    );
    let txn = TxnId(
        std::fs::read_to_string(root.join("READY"))
            .unwrap()
            .parse()
            .unwrap(),
    );
    let storage = Storage::local(root, true);
    let txns = txn_manager(Arc::clone(&storage.meta));
    assert_eq!(txns.recover_on_startup().await.unwrap(), 1);
    (storage, txn)
}

pub(super) fn kill_helper() {
    let Some(root) = std::env::var_os(KILL_ROOT) else {
        return;
    };
    let table = TableId(std::env::var(KILL_TABLE).unwrap().parse().unwrap());
    let value = std::env::var(KILL_VALUE).unwrap().parse().unwrap();
    let root = Path::new(&root);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let storage = Storage::local(root, true);
            let table = storage.catalog.get_table(table).await.unwrap().unwrap();
            let active = begin_write(&storage, &table, Some(KILL_LABEL)).await;
            let pending = storage.prepare(&table, active.txn().0, &[value]).await;
            // 用子进程实际取得的事务 ID 对照重启后的 label 查询。
            std::fs::write(root.join("READY"), active.txn().0.to_string()).unwrap();
            storage
                .format
                .faults()
                .hang_once(FaultPoint::BeforeMetaBatch, root.join("HANG"));
            storage
                .format
                .committer(Arc::clone(&storage.objects))
                .unwrap()
                .commit(
                    table.id,
                    pending,
                    txn_manager(Arc::clone(&storage.meta)).commit_extras(&active),
                )
                .await
                .unwrap();
            panic!("未进入提交握手");
        });
}

struct PinnedSnapshot {
    head: TableHead,
    expected: Vec<i64>,
    _guard: SnapshotPinGuard,
}

async fn check_gc(
    storage: &Storage,
    table: &TableMeta,
    sibling: &TableMeta,
    pinned: Option<&PinnedSnapshot>,
    dropped: &mut Vec<String>,
) {
    let mut live = Vec::new();
    for head in [storage.head(table).await, storage.head(sibling).await]
        .iter()
        .chain(pinned.map(|pin| &pin.head))
    {
        live.extend(current_live_paths(storage.objects.as_ref(), &head.snapshot_path).await);
    }
    storage.gc(dropped).await;
    storage.assert_present(&live).await;
    if let Some(pin) = pinned {
        // 用新格式实例重读历史快照，避免缓存掩盖已丢失的对象。
        let format = ColumnarFormat::new().with_meta(Arc::clone(&storage.meta));
        let handle = format.open(table, Arc::clone(&storage.objects)).unwrap();
        assert_eq!(
            scan_ids_at(handle.as_ref(), &pin.head, None).await,
            pin.expected
        );
    }
    storage.check_rows(sibling, &[42]).await;
}

async fn run_sequence(mut storage: Storage, root: Option<&Path>, steps: &[Step]) {
    let db = storage.catalog.create_database("db").await.unwrap();
    let mut table = storage.create(db, "t").await;
    let sibling = storage.create(db, "sibling").await;
    let committed_txn = if root.is_some() {
        let active = begin_write(&storage, &sibling, Some(COMMITTED_LABEL)).await;
        let pending = storage.prepare(&sibling, active.txn().0, &[42]).await;
        let extras = txn_manager(Arc::clone(&storage.meta)).commit_extras(&active);
        let outcome = storage
            .format
            .committer(Arc::clone(&storage.objects))
            .unwrap()
            .commit(sibling.id, pending, extras)
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
        Some(active.txn())
    } else {
        let pending = storage.prepare(&sibling, 1, &[42]).await;
        storage.commit(&sibling, pending).await;
        None
    };

    let mut expected = Vec::new();
    let mut version = Version(0);
    let mut dropped = Vec::new();
    let mut pinned = None;
    for (index, step) in steps.iter().enumerate() {
        let txn = index as u64 + 1000;
        match *step {
            Step::Append(value) => {
                let pending = storage.prepare(&table, txn, &[value, value]).await;
                expected.extend([value; 2]);
                expected.sort_unstable();
                version.0 += 1;
                assert_eq!(storage.commit(&table, pending).await, version);
            }
            Step::Abort(value) => {
                let marker = absent_value(value, &expected);
                let label = format!("aborted-write-{index}");
                let active = begin_write(&storage, &table, Some(&label)).await;
                let aborted_txn = active.txn();
                let mut writer = storage
                    .open(&table)
                    .writer(aborted_txn, write_opts(table.schema_version))
                    .await
                    .unwrap();
                writer.write(batch(&[marker])).await.unwrap();
                writer.abort().await.unwrap();
                txn_manager(Arc::clone(&storage.meta))
                    .abort(
                        active,
                        AbortReason {
                            message: "生成序列取消写入".to_owned(),
                        },
                    )
                    .await
                    .unwrap();
                check_label(
                    &storage,
                    &table,
                    &label,
                    aborted_txn,
                    marker,
                    TxnState::Aborted,
                )
                .await;
            }
            Step::Truncate => {
                // 固定 TRUNCATE 前的版本，让后续 GC 能验证已不属于当前版本的数据。
                let head = storage.head(&table).await;
                let guard = storage.pins.pin(table.id, &head.snapshot_path);
                pinned = Some(PinnedSnapshot {
                    head,
                    expected: expected.clone(),
                    _guard: guard,
                });
                let mut pending = storage.prepare(&table, txn, &[]).await;
                pending.op = CommitOp::Truncate;
                expected.clear();
                version.0 += 1;
                assert_eq!(storage.commit(&table, pending).await, version);
            }
            Step::Read => {
                let head = storage.head(&table).await;
                let handle = storage.open(&table);
                // 无排序保证的 LIMIT 1 可以返回模型中的任意一行。
                let rows = scan_ids_at(handle.as_ref(), &head, Some(1)).await;
                assert_eq!(rows.len(), expected.len().min(1));
                assert!(rows.iter().all(|row| expected.contains(row)));
            }
            Step::Drop => {
                pinned = None;
                dropped.push(storage.drop_table(&table, txn).await);
                // 经 catalog 分配新 TableId，重建同名空表，版本从零开始。
                let replacement = storage.create(db, &table.name).await;
                assert_ne!(replacement.id, table.id);
                assert!(storage.catalog.get_table(table.id).await.unwrap().is_none());
                let reopened = storage
                    .catalog
                    .table_by_name(db, &table.name)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(reopened.id, replacement.id);
                table = replacement;
                expected.clear();
                version = Version(0);
            }
            Step::Kill(value) => {
                pinned = None;
                let before = list_paths(storage.objects.as_ref()).await;
                let head = storage.head(&table).await;
                let root = root.expect("kill 序列须使用持久化元数据和对象目录");
                let marker = absent_value(value, &expected);
                let (reopened, killed_txn) =
                    restart_after_kill(storage, root, &table, marker).await;
                storage = reopened;
                check_label(
                    &storage,
                    &table,
                    KILL_LABEL,
                    killed_txn,
                    marker,
                    TxnState::Aborted,
                )
                .await;
                check_label(
                    &storage,
                    &sibling,
                    COMMITTED_LABEL,
                    committed_txn.unwrap(),
                    42,
                    TxnState::Visible,
                )
                .await;
                assert_eq!(storage.head(&table).await, head);
                storage.check_rows(&table, &expected).await;
                let abandoned = new_paths(&storage, &before).await;
                assert!(abandoned.iter().any(|path| path.contains("/snapshot/")));
                check_gc(&storage, &table, &sibling, None, &mut dropped).await;
                assert_removed(&storage, &abandoned).await;
            }
            Step::Gc(value) => {
                let pin = pinned.as_ref();
                // 先在没有进行中事务时执行，避免事务时间水位掩盖 pin 的保护。
                check_gc(&storage, &table, &sibling, pin, &mut dropped).await;
                let before = list_paths(storage.objects.as_ref()).await;
                let active = begin_write(&storage, &table, None).await;
                let _pending = storage.prepare(&table, active.txn().0, &[value]).await;
                let staging = new_paths(&storage, &before).await;
                check_gc(&storage, &table, &sibling, pin, &mut dropped).await;
                storage.assert_present(&staging).await;
                txn_manager(Arc::clone(&storage.meta))
                    .abort(
                        active,
                        AbortReason {
                            message: "完成 GC 保护断言".to_owned(),
                        },
                    )
                    .await
                    .unwrap();
                let expired = pinned.take().map(|pin| pin.head.snapshot_path);
                check_gc(&storage, &table, &sibling, None, &mut dropped).await;
                assert_removed(&storage, &staging).await;
                if let Some(expired) = expired {
                    assert_removed(&storage, &[expired]).await;
                }
            }
        }
        assert_eq!(
            storage.head(&table).await.version,
            version,
            "步骤 {index}：{step:?}"
        );
        storage.check_rows(&table, &expected).await;
    }
    check_gc(&storage, &table, &sibling, pinned.as_ref(), &mut dropped).await;
    storage.check_rows(&table, &expected).await;
}
