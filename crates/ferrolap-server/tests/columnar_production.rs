//! M4 Q7：列存生产路径。
//!
//! `ferrolapd` 带 `data_dir` 启动时使用列存表格式和按 `[storage] backend`
//! 构造的对象存储；`Engine::open()` 与默认 `backend = "memory"` 不变。覆盖：
//! 重启后数据与建表字段（M3）仍在、未实现的主键 / 唯一键写入仍报错（M2）、
//! TRUNCATE（`data_epoch`）、DROP（删除标记 `g/drop/` 与存储前缀）、`changes_between`、
//! 多次提交后查询不读 Snapshot / Manifest（快照缓存），以及对象不可变：同一
//! 路径不能再写，缓存也读不到新内容（架构师 M4 Q6b 定案第 1 条）。

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, CatalogStore, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor, ListPage,
    MemMetaStore, MetaCatalogStore, MetaError, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore,
    ReadOptions, Revision, WatchStart, WatchStream, decode_table_drop, drop_table_key,
    orphan_table_key, table_head_key,
};
use ferrolap_common::{Config, ErrorKind, TableId};
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::Engine;
use ferrolap_storage_api::{
    DurableLocalFileSystem, TableHead, Version, decode_snapshot, decode_table_head,
};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, future::join_all};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-q7-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn config(&self, extra: &str) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n{extra}",
                self.data().display()
            ),
        )
        .unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn exec(engine: &Engine, sql: &str) -> Result<Vec<Vec<String>>, ferrolap_common::Error> {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS Q7")
        .await?;
    session.execute_sql("USE Q7").await?;
    match session.execute_sql(sql).await? {
        QueryOutput::Affected { rows, .. } => Ok(vec![vec![rows.to_string()]]),
        QueryOutput::Rows { mut stream, .. } => {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                for row in 0..batch.num_rows() {
                    rows.push(
                        batch
                            .columns()
                            .iter()
                            .map(|column| {
                                if column.is_null(row) {
                                    "NULL".to_owned()
                                } else {
                                    array_value_to_string(column, row).unwrap()
                                }
                            })
                            .collect(),
                    );
                }
            }
            Ok(rows)
        }
    }
}

async fn sql(engine: &Engine, sql: &str) -> Vec<Vec<String>> {
    exec(engine, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

async fn ids(engine: &Engine, table: &str) -> Vec<i64> {
    sql(engine, &format!("SELECT Id FROM {table} ORDER BY Id"))
        .await
        .into_iter()
        .map(|row| row[0].parse().unwrap())
        .collect()
}

async fn table_id(engine: &Engine, name: &str) -> TableId {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db = catalog.database_by_name("Q7").await.unwrap().unwrap();
    catalog
        .table_by_name(db.id, name)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("table {name}"))
        .id
}

async fn head(engine: &Engine, table: TableId) -> TableHead {
    let raw = engine
        .metadata_store()
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    decode_table_head(&raw).unwrap()
}

/// 对象存储中的全部对象路径。
async fn object_paths(store: &dyn ObjectStore) -> BTreeSet<String> {
    store
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

/// `data_dir/storage` 下的全部文件（相对路径），即 local 后端写出的对象。
fn local_objects(root: &Path) -> BTreeSet<String> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeSet<String>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(root, root, &mut out);
    out
}

fn start(config: &Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}

/// 带 `data_dir` 与 `backend = "local"`：数据写成 `data_dir/storage` 下的 Parquet
/// 段，查询经 DataFusion 直接读 Parquet；重启后数据、建表字段都在，未实现的
/// 主键表写入仍报同样的错。
#[tokio::test(flavor = "multi_thread")]
async fn data_dir_server_persists_columnar_tables_across_restart() {
    let dir = ScratchDir::new("restart");
    let config = dir.config("backend = \"local\"\n");
    let server = start(&config);
    assert!(server.reads_parquet_directly());
    sql(
        &server,
        "CREATE TABLE Events (Id BIGINT NOT NULL, Tag VARCHAR(16)) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 3",
    )
    .await;
    sql(
        &server,
        "CREATE TABLE Keyed (Id INT NOT NULL, Note STRING) PRIMARY KEY (Id) PROPERTIES ('orientation'='column')",
    )
    .await;
    sql(
        &server,
        "INSERT INTO Events VALUES (1, 'a'), (2, 'b'), (3, NULL)",
    )
    .await;
    sql(&server, "INSERT INTO Events VALUES (10, 'c'), (11, 'd')").await;
    assert_eq!(ids(&server, "Events").await, [1, 2, 3, 10, 11]);
    let explain = sql(&server, "EXPLAIN SELECT Id FROM Events WHERE Id = 10")
        .await
        .concat()
        .join("\n");
    assert!(explain.contains("StorageScanExec"), "{explain}");
    assert!(explain.contains("DataSourceExec"), "{explain}");
    let show_events = sql(&server, "SHOW CREATE TABLE Events").await;
    let show_keyed = sql(&server, "SHOW CREATE TABLE Keyed").await;
    let parquet: Vec<_> = local_objects(&dir.data().join("storage"))
        .into_iter()
        .filter(|path| path.ends_with(".parquet"))
        .collect();
    assert!(parquet.len() >= 2, "{parquet:?}");
    server.close();
    drop(server);

    let server = start(&config);
    assert_eq!(ids(&server, "Events").await, [1, 2, 3, 10, 11]);
    assert_eq!(
        sql(&server, "SELECT Tag FROM Events WHERE Id = 3").await,
        [["NULL"]]
    );
    // M3：PRIMARY KEY / orientation / clustering_key 等建表字段持久化。
    assert_eq!(sql(&server, "SHOW CREATE TABLE Events").await, show_events);
    assert_eq!(sql(&server, "SHOW CREATE TABLE Keyed").await, show_keyed);
    // M2：未实现的主键表写入在列存路径上仍返回明确错误，不当作 Duplicate 写入。
    let error = exec(&server, "INSERT INTO Keyed VALUES (1, 'x')")
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Unsupported, "{error}");
    assert!(error.message().contains("primary key"), "{error}");
    sql(&server, "INSERT INTO Events VALUES (12, 'e')").await;
    assert_eq!(ids(&server, "Events").await, [1, 2, 3, 10, 11, 12]);
}

/// 用例前缀用的随机数：标准库 `RandomState` 每次以随机种子构造，免新增依赖。
fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u128(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    );
    hasher.finish()
}

/// 本机 MinIO 的 `[storage]` 追加段：`backend = "s3"` 与 `[storage.s3]`，前缀随机。
/// 被显式运行（`--ignored`）但缺少环境变量时直接失败，不静默跳过。
fn minio_storage(tag: &str) -> (String, ferrolap_common::StorageConfig) {
    let var = |name: &str| {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} must be set for the ignored S3 tests"))
    };
    let endpoint = var("FERROLAP_TEST_S3_ENDPOINT");
    let bucket = var("FERROLAP_TEST_S3_BUCKET");
    var("AWS_ACCESS_KEY_ID");
    var("AWS_SECRET_ACCESS_KEY");
    let prefix = format!("ferrolapd-{tag}-{:016x}{:016x}", random_u64(), random_u64());
    let extra = format!(
        "backend = \"s3\"\n[storage.s3]\nendpoint = \"{endpoint}\"\nbucket = \"{bucket}\"\nprefix = \"{prefix}\"\n"
    );
    let storage = ferrolap_common::StorageConfig {
        backend: ferrolap_common::StorageBackend::S3,
        s3: Some(ferrolap_common::StorageS3Config {
            endpoint,
            bucket,
            prefix,
            region: "us-east-1".to_owned(),
            allow_http: false,
        }),
        ..Default::default()
    };
    (extra, storage)
}

/// 尽力删除前缀下的全部对象：单个删除失败不中断，列举失败直接返回。
async fn purge_best_effort(store: Arc<dyn ObjectStore>) {
    let Ok(paths) = store
        .list(None)
        .map_ok(|meta| meta.location)
        .try_collect::<Vec<_>>()
        .await
    else {
        return;
    };
    for path in paths {
        let _ = store.delete(&path).await;
    }
}

/// 用例前缀守卫：Drop 时（含断言失败的 panic 展开）在独立线程上尽力清理前缀，
/// 不掩盖原始失败。成功路径调用 [`PrefixGuard::purge`] 并确认前缀已空。
struct PrefixGuard(Arc<dyn ObjectStore>, Option<Arc<HoldingStore>>);

impl PrefixGuard {
    fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self(store, None)
    }

    /// 清理前先让闸门拒绝新写入，并等闸门内已开始的写入全部结束（上限覆盖 S3
    /// 客户端的总重试预算），避免清理之后才有对象落盘。
    fn draining(store: Arc<dyn ObjectStore>, holding: Arc<HoldingStore>) -> Self {
        Self(store, Some(holding))
    }

    async fn purge(&self) {
        purge_best_effort(Arc::clone(&self.0)).await;
        let left = object_paths(self.0.as_ref()).await;
        assert!(
            left.is_empty(),
            "objects left under the test prefix: {left:?}"
        );
    }
}

impl Drop for PrefixGuard {
    fn drop(&mut self) {
        if let Some(holding) = &self.1
            && std::thread::panicking()
        {
            holding.aborted.store(true, Ordering::SeqCst);
            let deadline = std::time::Instant::now() + Duration::from_secs(200);
            while holding.inflight.load(Ordering::SeqCst) > 0
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let store = Arc::clone(&self.0);
        let _ = std::thread::spawn(move || {
            if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                runtime.block_on(purge_best_effort(store));
            }
        })
        .join();
    }
}

/// M4-04 端到端：`ferrolapd` 经产品后端工厂接本机 MinIO（`backend = "s3"`）。
/// 启动探测通过且不留探测对象；建表、写入后重启，数据与建表字段仍在，Parquet
/// 段写在该前缀下；关闭顺序与 local 相同（`Server::close`）。
#[tokio::test(flavor = "multi_thread")]
#[ignore = "需要本机 MinIO：FERROLAP_TEST_S3_ENDPOINT / _BUCKET 与 AWS 凭据环境变量"]
async fn s3_server_persists_columnar_tables_across_restart() {
    let dir = ScratchDir::new("s3-restart");
    let (extra, storage) = minio_storage("restart");
    let objects = ferrolap_storage_api::build_object_store(&storage).unwrap();
    let guard = PrefixGuard::new(Arc::clone(&objects));
    let config = dir.config(&extra);
    let server = start(&config);
    assert!(server.reads_parquet_directly());
    sql(
        &server,
        "CREATE TABLE Events (Id BIGINT NOT NULL, Tag VARCHAR(16)) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 3",
    )
    .await;
    sql(
        &server,
        "INSERT INTO Events VALUES (1, 'a'), (2, 'b'), (3, NULL)",
    )
    .await;
    sql(&server, "INSERT INTO Events VALUES (10, 'c'), (11, 'd')").await;
    assert_eq!(ids(&server, "Events").await, [1, 2, 3, 10, 11]);
    let show_events = sql(&server, "SHOW CREATE TABLE Events").await;
    let stored = object_paths(objects.as_ref()).await;
    let parquet = stored.iter().filter(|p| p.ends_with(".parquet")).count();
    assert!(parquet >= 2, "{stored:?}");
    assert!(
        stored.iter().all(|p| !p.starts_with("_ferrolap/probe/")),
        "the startup probe object must be deleted: {stored:?}"
    );
    assert!(
        !dir.data().join("storage").exists(),
        "s3 writes no local objects"
    );
    server.close();
    drop(server);

    let server = start(&config);
    assert_eq!(ids(&server, "Events").await, [1, 2, 3, 10, 11]);
    assert_eq!(
        sql(&server, "SELECT Tag FROM Events WHERE Id = 3").await,
        [["NULL"]]
    );
    assert_eq!(sql(&server, "SHOW CREATE TABLE Events").await, show_events);
    sql(&server, "INSERT INTO Events VALUES (12, 'e')").await;
    assert_eq!(ids(&server, "Events").await, [1, 2, 3, 10, 11, 12]);
    server.close();
    assert!(server.is_closed());
    drop(server);
    let stored = object_paths(objects.as_ref()).await;
    assert!(
        stored.iter().all(|p| !p.starts_with("_ferrolap/probe/")),
        "the startup probe object must be deleted: {stored:?}"
    );
    guard.purge().await;
}

/// 包在 S3 对象存储外的闸门：挡住下一个匹配的数据段 put，直到测试放行；封账后
/// 完成的 put 记为迟到写入。
struct HoldingStore {
    inner: Arc<dyn ObjectStore>,
    hold: Mutex<
        Option<(
            std::sync::mpsc::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    sealed: AtomicBool,
    /// 用例失败时置位：此后拒绝一切写入，避免清理前缀之后才有对象落盘。
    aborted: AtomicBool,
    /// 已通过闸门、尚未结束的写入数。
    inflight: AtomicUsize,
    late: Mutex<Vec<String>>,
}

/// 写入结束（含被取消）时把在途计数减一。
struct Inflight<'a>(&'a AtomicUsize);

impl<'a> Inflight<'a> {
    fn enter(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl HoldingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            hold: Mutex::new(None),
            sealed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            inflight: AtomicUsize::new(0),
            late: Mutex::new(Vec::new()),
        }
    }

    fn arm(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (reached_tx, reached_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *self.hold.lock().unwrap() = Some((reached_tx, release_rx));
        (reached_rx, release_tx)
    }

    fn seal(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }

    fn late(&self) -> Vec<String> {
        self.late.lock().unwrap().clone()
    }

    fn refuse_if_aborted(&self) -> object_store::Result<()> {
        if self.aborted.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "HoldingStore",
                source: "test aborted".into(),
            });
        }
        Ok(())
    }
}

/// 失败路径的兜底：Drop 时先让闸门拒绝一切写入，再放行被挡住的 put。
struct AbortOnDrop {
    store: Arc<HoldingStore>,
    release: Option<tokio::sync::oneshot::Sender<()>>,
}

impl AbortOnDrop {
    fn release(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if self.release.is_some() || std::thread::panicking() {
            self.store.aborted.store(true, Ordering::SeqCst);
        }
        self.release();
    }
}

impl fmt::Debug for HoldingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HoldingStore({})", self.inner)
    }
}

impl fmt::Display for HoldingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HoldingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for HoldingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let held = if location.as_ref().ends_with(".parquet") {
            self.hold.lock().unwrap().take()
        } else {
            None
        };
        if let Some((reached, release)) = held {
            let _ = reached.send(());
            let _ = release.await;
        }
        let _inflight = Inflight::enter(&self.inflight);
        self.refuse_if_aborted()?;
        let result = self.inner.put_opts(location, payload, opts).await;
        if result.is_ok() && self.sealed.load(Ordering::SeqCst) {
            self.late.lock().unwrap().push(location.to_string());
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let _inflight = Inflight::enter(&self.inflight);
        self.refuse_if_aborted()?;
        if self.sealed.load(Ordering::SeqCst) {
            self.late.lock().unwrap().push(location.to_string());
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let _inflight = Inflight::enter(&self.inflight);
        self.refuse_if_aborted()?;
        if self.sealed.load(Ordering::SeqCst) {
            self.late.lock().unwrap().push(to.to_string());
        }
        self.inner.copy_opts(from, to, options).await
    }
}

/// M4-04 / M4 Q7：S3 上有在途数据段写入时，`close()` 等它完成才返回，期间 LOCK
/// 一直被持有；返回即已释放 LOCK，此后该前缀下不再出现新对象，关闭后的写入被拒。
#[tokio::test(flavor = "multi_thread")]
#[ignore = "需要本机 MinIO：FERROLAP_TEST_S3_ENDPOINT / _BUCKET 与 AWS 凭据环境变量"]
async fn s3_close_holds_lock_until_in_flight_put_finishes() {
    const WAIT: Duration = Duration::from_secs(60);
    let dir = ScratchDir::new("s3-close");
    let (extra, storage) = minio_storage("close");
    let objects = ferrolap_storage_api::build_object_store(&storage).unwrap();
    let config = dir.config(&extra);
    let holding = Arc::new(HoldingStore::new(Arc::clone(&objects)));
    let guard = PrefixGuard::draining(Arc::clone(&objects), Arc::clone(&holding));
    let server = ferrolap_server::run_with_objects(&config, holding.clone()).unwrap();
    sql(
        &server,
        "CREATE TABLE T (Id BIGINT NOT NULL) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 1",
    )
    .await;

    // 引擎实际使用的对象存储句柄（产品关闭栅栏包在闸门外）。
    let engine_store = server.object_store();
    let (reached, release) = holding.arm();
    let mut release = AbortOnDrop {
        store: Arc::clone(&holding),
        release: Some(release),
    };
    let writer = Arc::clone(&server);
    let insert = tokio::spawn(async move { exec(&writer, "INSERT INTO T VALUES (1)").await });
    tokio::task::spawn_blocking(move || reached.recv_timeout(WAIT))
        .await
        .unwrap()
        .expect("the INSERT reached the S3 segment put");

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let closing = Arc::clone(&server);
    let sealing = Arc::clone(&holding);
    let closer = std::thread::spawn(move || {
        closing.close();
        // close 返回时 LOCK 已释放：立刻封账。
        sealing.seal();
        done_tx.send(()).unwrap();
    });
    assert!(
        matches!(
            done_rx.recv_timeout(Duration::from_millis(500)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ),
        "close returned before the admitted S3 put was released"
    );
    let err = ferrolap_server::run_with(Some(&config)).unwrap_err();
    assert_eq!(
        err.kind(),
        &ErrorKind::Conflict,
        "LOCK must stay held until close finishes: {err}"
    );

    release.release();
    tokio::task::spawn_blocking(move || done_rx.recv_timeout(WAIT))
        .await
        .unwrap()
        .expect("close finished after the S3 put was released");
    closer.join().unwrap();
    assert!(server.is_closed());
    let _ = insert.await.unwrap();
    // 关闭栅栏：经引擎的对象存储句柄直接写一个新 key，须被拒绝且不落盘。
    let after_close = ObjectPath::from("after-close/probe.bin");
    let refused = engine_store
        .put(&after_close, PutPayload::from_static(b"late"))
        .await
        .expect_err("the closed object store fence must refuse new writes");
    assert!(
        refused.to_string().contains("object store is closed"),
        "{refused}"
    );

    let sealed = object_paths(objects.as_ref()).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        holding.late(),
        Vec::<String>::new(),
        "object puts after LOCK release"
    );
    assert_eq!(
        object_paths(objects.as_ref()).await,
        sealed,
        "the S3 prefix grew after LOCK release"
    );
    assert!(!sealed.contains(after_close.as_ref()), "{sealed:?}");
    drop(engine_store);
    drop(server);

    // LOCK 已释放：同一 data_dir 可立即再次打开（走产品工厂与启动探测）。
    let next = start(&config);
    next.close();
    drop(next);
    guard.purge().await;
}

/// 默认值不变：不写 `backend` 时对象存储仍是 memory（不建 `data_dir/storage`），
/// 引擎仍走列存；`Engine::open()` 仍是 memory 路径。
#[tokio::test(flavor = "multi_thread")]
async fn default_backend_stays_memory_and_engine_open_is_unchanged() {
    assert!(!Engine::open().reads_parquet_directly());
    let dir = ScratchDir::new("default");
    let server = start(&dir.config(""));
    assert!(server.reads_parquet_directly());
    sql(&server, "CREATE TABLE T (Id INT NOT NULL)").await;
    sql(&server, "INSERT INTO T VALUES (1), (2)").await;
    assert_eq!(ids(&server, "T").await, [1, 2]);
    assert!(!dir.data().join("storage").exists());
}

/// TRUNCATE：`data_epoch` 前进，旧段留给 GC（Q8），之后的写入只看到新数据；
/// `changes_between` 跨 TRUNCATE 报告 `truncated`。
#[tokio::test(flavor = "multi_thread")]
async fn truncate_advances_epoch_and_changes_between_reports_it() {
    let dir = ScratchDir::new("truncate");
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let server = ferrolap_server::run_with_objects(&dir.config(""), Arc::clone(&objects)).unwrap();
    sql(
        &server,
        "CREATE TABLE T (Id INT NOT NULL) DUPLICATE KEY (Id)",
    )
    .await;
    let id = table_id(&server, "T").await;
    let created = head(&server, id).await;
    sql(&server, "INSERT INTO T VALUES (1), (2)").await;
    sql(&server, "INSERT INTO T VALUES (3)").await;
    let before = head(&server, id).await;
    assert_eq!(before.version, Version(created.version.0 + 2));
    let changes = server
        .changes_between(id, created.version, before.version)
        .await
        .unwrap();
    assert!(!changes.truncated);
    assert!(changes.removed.is_empty());
    assert!(changes.added.len() >= 2, "{changes:?}");
    let old_files: BTreeSet<String> = changes.added.iter().map(|f| f.path.clone()).collect();

    sql(&server, "TRUNCATE TABLE T").await;
    let truncated = head(&server, id).await;
    assert_eq!(truncated.data_epoch, before.data_epoch + 1);
    assert!(ids(&server, "T").await.is_empty());
    let stored = object_paths(objects.as_ref()).await;
    assert!(old_files.is_subset(&stored), "旧段留给 GC");

    sql(&server, "INSERT INTO T VALUES (7)").await;
    assert_eq!(ids(&server, "T").await, [7]);
    let after = head(&server, id).await;
    let changes = server
        .changes_between(id, before.version, after.version)
        .await
        .unwrap();
    assert!(changes.truncated, "{changes:?}");
    assert!(!changes.added.is_empty());
    assert!(
        changes.added.iter().all(|f| !old_files.contains(&f.path)),
        "{changes:?}"
    );
}

/// DROP TABLE：写入删除标记 `g/drop/{table_id}`（不是建表失败用的
/// `g/orphan/` 孤儿墓碑），标记里的 `storage_prefix`（带结尾 `/`）恰好覆盖
/// 该表的全部对象、不覆盖其他表；对象留给 GC（Q8）。同名重建得到新的空表。
#[tokio::test(flavor = "multi_thread")]
async fn drop_table_writes_tombstone_with_exact_prefix() {
    let dir = ScratchDir::new("drop");
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let server = ferrolap_server::run_with_objects(&dir.config(""), Arc::clone(&objects)).unwrap();
    // 多建几张表，让表 ID 跨过一位数（例如 tbl_1 与 tbl_10），检验前缀按路径段匹配。
    for n in 0..10 {
        sql(&server, &format!("CREATE TABLE T{n} (Id INT NOT NULL)")).await;
        sql(&server, &format!("INSERT INTO T{n} VALUES ({n})")).await;
    }
    let dropped = table_id(&server, "T0").await;
    let raw_head = head(&server, dropped).await;
    sql(&server, "DROP TABLE T0").await;

    let metadata = server.metadata_store();
    let raw = metadata
        .get(drop_table_key(dropped).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("drop marker");
    let marker = decode_table_drop(&raw).unwrap();
    assert!(marker.storage_prefix.ends_with('/'), "{marker:?}");
    assert!(
        raw_head.snapshot_path.starts_with(&marker.storage_prefix),
        "{marker:?} {raw_head:?}"
    );
    assert!(
        metadata
            .get(orphan_table_key(dropped).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .is_none()
    );
    let all = object_paths(objects.as_ref()).await;
    let under = |prefix: &str| {
        all.iter()
            .filter(|path| path.starts_with(prefix))
            .cloned()
            .collect::<BTreeSet<_>>()
    };
    let dropped_objects = under(&marker.storage_prefix);
    assert!(
        dropped_objects
            .iter()
            .any(|path| path.ends_with(".parquet")),
        "对象留给 GC：{dropped_objects:?}"
    );
    for n in 1..10 {
        let other = head(&server, table_id(&server, &format!("T{n}")).await).await;
        let prefix = ferrolap_storage_api::prefix_from_snapshot_path(&other.snapshot_path).unwrap();
        assert_ne!(prefix, marker.storage_prefix);
        assert!(under(&prefix).is_disjoint(&dropped_objects));
        assert_eq!(ids(&server, &format!("T{n}")).await, [n]);
    }
    let error = exec(&server, "SELECT * FROM T0").await.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::TableNotFound, "{error}");
    sql(&server, "CREATE TABLE T0 (Id INT NOT NULL)").await;
    assert!(ids(&server, "T0").await.is_empty());
    assert_ne!(table_id(&server, "T0").await, dropped);
}

/// 记录 GET 路径的对象存储。
#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    record: AtomicBool,
    gets: Mutex<Vec<String>>,
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if self.record.load(Ordering::SeqCst) {
            self.gets.lock().unwrap().push(location.to_string());
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// 快照缓存接在引擎上：多次提交后查询只读数据文件，不读 Snapshot / Manifest；
/// 命中计在引擎的快照缓存（即 `/metrics` 读取的那个实例）上。
#[tokio::test(flavor = "multi_thread")]
async fn queries_after_many_commits_read_only_data_files() {
    const COMMITS: i64 = 200;
    let dir = ScratchDir::new("cache");
    let store = Arc::new(CountingStore::default());
    let server = ferrolap_server::run_with_objects(&dir.config(""), store.clone()).unwrap();
    sql(
        &server,
        "CREATE TABLE T (Id BIGINT NOT NULL) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 1",
    )
    .await;
    for n in 0..COMMITS {
        sql(&server, &format!("INSERT INTO T VALUES ({n})")).await;
    }
    // Manifest 合并默认开启：先同步收口维护任务，再量查询的对象读取，避免
    // 后台合并读 Manifest 与查询窗口混在一起。收口后的当前 Snapshot 由提交
    // 路径写入快照缓存，随后查询应只读数据文件。
    server.merge_due_manifests().await.unwrap();
    let id = table_id(&server, "T").await;
    let current = head(&server, id).await;
    let before = server.snapshot_cache_metrics();
    store.record.store(true, Ordering::SeqCst);
    for n in [0, COMMITS / 2, COMMITS - 1] {
        assert_eq!(
            sql(&server, &format!("SELECT Id FROM T WHERE Id = {n}")).await,
            [[n.to_string()]]
        );
    }
    store.record.store(false, Ordering::SeqCst);
    let gets = store.gets.lock().unwrap().clone();
    assert!(!gets.is_empty());
    for path in &gets {
        assert!(path.ends_with(".parquet"), "只读数据文件：{path}");
        assert_ne!(path, &current.snapshot_path);
    }
    let after = server.snapshot_cache_metrics();
    assert!(after.hits >= before.hits + 3, "{before:?} → {after:?}");
    assert_eq!(after.misses, before.misses, "没有快照缓存未命中");
    assert!(after.entries >= 1);
    let metadata = server.metadata_cache_metrics();
    assert!(metadata.key_lookup_misses > 0, "{metadata:?}");
}

/// 对象不可变（架构师 M4 Q6b 定案第 1 条）：Snapshot、Manifest、Parquet 段
/// 都不能按原路径再写（memory 与 local 后端都以 `AlreadyExists` 拒绝），
/// 写入失败后快照缓存与 Parquet 元数据缓存都读不到新内容，查询结果不变。
#[tokio::test(flavor = "multi_thread")]
async fn published_objects_cannot_be_rewritten_and_caches_see_old_content() {
    let dir = ScratchDir::new("immutable");
    let server = start(&dir.config("backend = \"local\"\n"));
    sql(
        &server,
        "CREATE TABLE T (Id BIGINT NOT NULL, Tag STRING) DUPLICATE KEY (Id)",
    )
    .await;
    sql(&server, "INSERT INTO T VALUES (1, 'old'), (2, 'old')").await;
    let id = table_id(&server, "T").await;
    let current = head(&server, id).await;
    let rows = sql(&server, "SELECT Id, Tag FROM T ORDER BY Id").await;
    // 第一次查询之后两个缓存都已有条目。
    let snapshot_before = server.snapshot_cache_metrics();
    let metadata_before = server.metadata_cache_metrics();
    assert!(snapshot_before.entries >= 1);
    assert!(metadata_before.entries >= 1);

    // 独立打开同一 `data_dir/storage`，模拟任何写入方。
    let local = DurableLocalFileSystem::open(dir.data().join("storage")).unwrap();
    let snapshot_bytes = local
        .get(&ObjectPath::from(current.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot =
        decode_snapshot(&current.snapshot_path, &snapshot_bytes).expect("published snapshot");
    let manifest = snapshot.manifests[0].path.clone();
    let segment = local_objects(&dir.data().join("storage"))
        .into_iter()
        .find(|path| path.ends_with(".parquet"))
        .expect("parquet segment");
    for path in [current.snapshot_path.as_str(), manifest.as_str(), &segment] {
        let location = ObjectPath::parse(path).unwrap();
        let original = local.get(&location).await.unwrap().bytes().await.unwrap();
        let error = local
            .put_opts(
                &location,
                PutPayload::from_static(b"replacement"),
                PutMode::Create.into(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, object_store::Error::AlreadyExists { .. }),
            "{path}: {error}"
        );
        let unchanged = local.get(&location).await.unwrap().bytes().await.unwrap();
        assert_eq!(unchanged, original, "{path} 内容不变");

        let memory = InMemory::new();
        memory
            .put(&location, PutPayload::from(original.clone()))
            .await
            .unwrap();
        let error = memory
            .put_opts(
                &location,
                PutPayload::from_static(b"replacement"),
                PutMode::Create.into(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, object_store::Error::AlreadyExists { .. }),
            "{path}: {error}"
        );
    }

    assert_eq!(
        sql(&server, "SELECT Id, Tag FROM T ORDER BY Id").await,
        rows
    );
    let snapshot_after = server.snapshot_cache_metrics();
    let metadata_after = server.metadata_cache_metrics();
    assert!(snapshot_after.hits > snapshot_before.hits);
    assert_eq!(snapshot_after.misses, snapshot_before.misses);
    assert!(metadata_after.key_lookup_hits > metadata_before.key_lookup_hits);
    assert_eq!(
        metadata_after.key_lookup_misses,
        metadata_before.key_lookup_misses
    );
    assert_eq!(head(&server, id).await, current);
}

/// M4-D02：多会话并发 INSERT 同一 Duplicate 表。冲突重试不得再写数据文件与 Manifest。
/// 冲突重试次数取 `storage.commit_max_retries` 默认值（10）；用尽路径见
/// `commit_retry_limit_follows_config_and_does_not_rewrite_files`。
#[derive(Debug)]
struct WriteAttemptStore {
    inner: InMemory,
    attempts: Mutex<Vec<(String, bool)>>,
    manifests: std::sync::atomic::AtomicUsize,
    writers: usize,
    barrier: tokio::sync::Barrier,
}

impl WriteAttemptStore {
    fn new(writers: usize) -> Self {
        Self {
            inner: InMemory::new(),
            attempts: Mutex::new(Vec::new()),
            manifests: std::sync::atomic::AtomicUsize::new(0),
            writers,
            barrier: tokio::sync::Barrier::new(writers),
        }
    }

    fn record(&self, path: &str, ok: bool) {
        self.attempts.lock().unwrap().push((path.to_owned(), ok));
    }

    async fn after_manifest(&self) {
        let arrived = self.manifests.fetch_add(1, Ordering::SeqCst) + 1;
        if arrived <= self.writers {
            self.barrier.wait().await;
        }
    }

    fn attempts(&self) -> Vec<(String, bool)> {
        self.attempts.lock().unwrap().clone()
    }
}

impl fmt::Display for WriteAttemptStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WriteAttemptStore")
    }
}

#[async_trait]
impl ObjectStore for WriteAttemptStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let path = location.to_string();
        let result = self.inner.put_opts(location, payload, opts).await;
        self.record(&path, result.is_ok());
        if result.is_ok() && path.contains("/manifest/") {
            self.after_manifest().await;
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let path = to.to_string();
        let result = self.inner.copy_opts(from, to, options).await;
        self.record(&path, result.is_ok());
        result
    }
}

fn is_data_path(path: &str) -> bool {
    path.contains("/data/") || path.ends_with(".parquet") || path.ends_with(".arrow")
}

fn counts_by_path(
    attempts: &[(String, bool)],
    keep: impl Fn(&str) -> bool,
) -> HashMap<String, usize> {
    let mut counts = HashMap::new();
    for (path, _) in attempts {
        if keep(path) {
            *counts.entry(path.clone()).or_insert(0) += 1;
        }
    }
    counts
}

/// 武装后将第一次表头 CAS 回报为 Conflict，迫使提交路径走冲突重试。
struct ConflictOnceMeta {
    store: MemMetaStore,
    armed: AtomicBool,
    injected: AtomicUsize,
}

impl ConflictOnceMeta {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            store: MemMetaStore::new(),
            armed: AtomicBool::new(false),
            injected: AtomicUsize::new(0),
        })
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    fn injected(&self) -> usize {
        self.injected.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetaStore for ConflictOnceMeta {
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        if self.armed.load(Ordering::SeqCst) {
            for op in &ops {
                if let MetaOp::Expect { key, .. } = op
                    && key.0.starts_with(b"t/head/")
                    && self.injected.fetch_add(1, Ordering::SeqCst) == 0
                {
                    let actual = self
                        .store
                        .get(key.0.as_ref(), ReadOptions::default())
                        .await?;
                    return Ok(BatchOutcome::Conflict {
                        key: key.clone(),
                        actual,
                    });
                }
            }
        }
        self.store.write_batch(ops).await
    }

    async fn get(&self, key: &[u8], opts: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.store.get(key, opts).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opts: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.store.list(range, limit, cursor, opts).await
    }

    async fn next_id(&self, seq: IdSequence, count: u64) -> MetaResult<Range<u64>> {
        self.store.next_id(seq, count).await
    }

    fn limits(&self) -> MetaLimits {
        self.store.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opts: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.store.get_many(keys, opts).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.store.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.store.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.store.lease_revoke(id).await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.store.watch(range, start).await
    }
}

/// M4-D02：多会话并发 INSERT 同一 Duplicate 表。先让各会话写完数据文件与
/// Manifest，再一起进入提交，以确定性地触发至少一次表头 CAS 冲突重试。
/// 写入尝试按路径记录（含同路径重复尝试）；冲突重试不得再写数据文件与 Manifest。
/// 冲突重试次数取 `storage.commit_max_retries` 默认值（10）；用尽路径见
/// `commit_retry_limit_follows_config_and_does_not_rewrite_files`。
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_sessions_insert_same_duplicate_table() {
    const WRITERS: usize = 8;
    let dir = ScratchDir::new("concurrent-insert");
    let objects = Arc::new(WriteAttemptStore::new(WRITERS));
    let meta = ConflictOnceMeta::new();
    let config = Config::load_path(&dir.config("")).unwrap();
    let engine = Arc::new(
        ferrolap_server::open_columnar_engine(
            &config,
            meta.clone(),
            objects.clone() as Arc<dyn ObjectStore>,
        )
        .unwrap(),
    );
    sql(
        &engine,
        "CREATE TABLE T (Id INT NOT NULL) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 1",
    )
    .await;
    meta.arm();

    let inserts = (1..=WRITERS as i64).map(|id| {
        let engine = Arc::clone(&engine);
        async move {
            let session = engine.open_embedded_session();
            session
                .execute_sql("CREATE DATABASE IF NOT EXISTS Q7")
                .await
                .unwrap();
            session.execute_sql("USE Q7").await.unwrap();
            session
                .execute_sql(&format!("INSERT INTO T VALUES ({id})"))
                .await
                .map(|_| id)
        }
    });
    let results = tokio::time::timeout(Duration::from_secs(30), join_all(inserts))
        .await
        .expect("concurrent Duplicate INSERT timed out");
    let mut committed = Vec::new();
    for result in results {
        committed.push(result.expect("Duplicate INSERT should succeed or retry to success"));
    }
    committed.sort_unstable();
    assert_eq!(committed, (1..=WRITERS as i64).collect::<Vec<_>>());
    assert_eq!(ids(&engine, "T").await, committed);

    let attempts = objects.attempts();
    let data = counts_by_path(&attempts, is_data_path);
    let manifests = counts_by_path(&attempts, |path| path.contains("/manifest/"));
    let snapshots = counts_by_path(&attempts, |path| path.contains("/snapshot/"));
    assert_eq!(
        data.len(),
        WRITERS,
        "each successful INSERT writes one data file, attempts={attempts:?}"
    );
    assert_eq!(
        manifests.len(),
        WRITERS,
        "each successful INSERT writes one Manifest, attempts={attempts:?}"
    );
    for (path, count) in data.iter().chain(manifests.iter()) {
        assert_eq!(
            *count, 1,
            "retries must not attempt to rewrite {path}, attempts={attempts:?}"
        );
    }
    assert!(
        meta.injected() >= 1,
        "the first table-head CAS must be turned into a conflict"
    );
    let snapshot_attempts: usize = snapshots.values().sum();
    assert!(
        snapshot_attempts > WRITERS + 1,
        "at least one conflict retry must write an extra Snapshot (got {snapshot_attempts}, attempts={attempts:?})"
    );
    for (path, count) in &snapshots {
        assert_eq!(
            *count, 1,
            "Snapshot path must not be rewritten: {path}, attempts={attempts:?}"
        );
    }
}

const FAULT_OFF: u8 = 0;
const FAULT_HEAD_CONFLICT: u8 = 1;
const FAULT_FAIL_BEFORE_APPLY: u8 = 2;
const FAULT_UNKNOWN_AFTER_APPLY: u8 = 3;
const FAULT_UNKNOWN_BEFORE_APPLY: u8 = 4;

/// MetaStore 边界的故障注入（存储设计 §5.5）：只拦截带表头 `Expect` 的
/// `write_batch`，即提交路径的表头 CAS。redb `txn.commit()` 内部不可注入，
/// 由进程级 kill 用例覆盖；这里覆盖「表头始终冲突」「apply 前失败」、
/// 「apply 后返回 OutcomeUnknown（批次实际已生效）」与「未 apply 就返回
/// OutcomeUnknown（批次未生效）」。
struct FaultMeta {
    store: MemMetaStore,
    mode: AtomicU8,
    head_batches: AtomicUsize,
}

impl FaultMeta {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            store: MemMetaStore::new(),
            mode: AtomicU8::new(FAULT_OFF),
            head_batches: AtomicUsize::new(0),
        })
    }

    fn set(&self, mode: u8) {
        self.head_batches.store(0, Ordering::SeqCst);
        self.mode.store(mode, Ordering::SeqCst);
    }

    fn head_batches(&self) -> usize {
        self.head_batches.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetaStore for FaultMeta {
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        let head = ops.iter().find_map(|op| match op {
            MetaOp::Expect { key, .. } if key.0.starts_with(b"t/head/") => Some(key.clone()),
            _ => None,
        });
        let mode = self.mode.load(Ordering::SeqCst);
        let Some(key) = head.filter(|_| mode != FAULT_OFF) else {
            return self.store.write_batch(ops).await;
        };
        self.head_batches.fetch_add(1, Ordering::SeqCst);
        match mode {
            FAULT_HEAD_CONFLICT => {
                let actual = self
                    .store
                    .get(key.0.as_ref(), ReadOptions::default())
                    .await?;
                Ok(BatchOutcome::Conflict { key, actual })
            }
            FAULT_FAIL_BEFORE_APPLY => Err(MetaError::Unavailable),
            FAULT_UNKNOWN_BEFORE_APPLY => Err(MetaError::OutcomeUnknown),
            FAULT_UNKNOWN_AFTER_APPLY => {
                let outcome = self.store.write_batch(ops).await?;
                assert!(
                    matches!(outcome, BatchOutcome::Applied { .. }),
                    "the injected batch must really apply: {outcome:?}"
                );
                Err(MetaError::OutcomeUnknown)
            }
            other => panic!("unknown fault mode {other}"),
        }
    }

    async fn get(&self, key: &[u8], opts: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.store.get(key, opts).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opts: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.store.list(range, limit, cursor, opts).await
    }

    async fn next_id(&self, seq: IdSequence, count: u64) -> MetaResult<Range<u64>> {
        self.store.next_id(seq, count).await
    }

    fn limits(&self) -> MetaLimits {
        self.store.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opts: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.store.get_many(keys, opts).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.store.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.store.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.store.lease_revoke(id).await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.store.watch(range, start).await
    }
}

struct FaultFixture {
    _dir: ScratchDir,
    meta: Arc<FaultMeta>,
    objects: Arc<WriteAttemptStore>,
    engine: Engine,
    table: TableId,
}

async fn fault_fixture(tag: &str, extra: &str) -> FaultFixture {
    let dir = ScratchDir::new(tag);
    let meta = FaultMeta::new();
    let objects = Arc::new(WriteAttemptStore::new(1));
    let config = Config::load_path(&dir.config(extra)).unwrap();
    config.validate().unwrap();
    let engine = ferrolap_server::open_columnar_engine(
        &config,
        meta.clone(),
        objects.clone() as Arc<dyn ObjectStore>,
    )
    .unwrap();
    sql(
        &engine,
        "CREATE TABLE T (Id INT NOT NULL) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 1",
    )
    .await;
    let table = table_id(&engine, "T").await;
    FaultFixture {
        _dir: dir,
        meta,
        objects,
        engine,
        table,
    }
}

/// M4-D02 / 存储设计 §5.5：表头 CAS 始终冲突时，提交恰好尝试
/// `commit_max_retries + 1` 次，用尽返回可重试的 Conflict（MySQL 1105 / HY000）；
/// 数据文件与 Manifest 只写一次，每次尝试各写一个新 Snapshot，表头不动。
#[tokio::test(flavor = "multi_thread")]
async fn commit_retry_limit_follows_config_and_does_not_rewrite_files() {
    for (extra, attempts) in [
        ("commit_max_retries = 0\n", 1),
        ("commit_max_retries = 3\n", 4),
        ("", 11),
    ] {
        let fixture = fault_fixture("retry-limit", extra).await;
        let before = head(&fixture.engine, fixture.table).await;
        let writes_before = fixture.objects.attempts().len();
        fixture.meta.set(FAULT_HEAD_CONFLICT);

        let error = exec(&fixture.engine, "INSERT INTO T VALUES (1)")
            .await
            .expect_err("every table-head CAS conflicts, so the INSERT must fail");
        assert_eq!(error.kind(), &ErrorKind::Conflict, "{extra:?}: {error}");
        assert!(error.retryable(), "{extra:?}: {error}");
        assert_eq!(
            error.message(),
            "table head commit retry limit exceeded",
            "{extra:?}"
        );
        let mapped = ferrolap_protocol_mysql::map_error_kind(error.kind());
        assert_eq!((mapped.errno, mapped.sqlstate), (1105, "HY000"));
        assert_eq!(
            fixture.meta.head_batches(),
            attempts,
            "{extra:?}: total attempts must be commit_max_retries + 1"
        );

        let attempts_log = fixture.objects.attempts()[writes_before..].to_vec();
        let data = counts_by_path(&attempts_log, is_data_path);
        let manifests = counts_by_path(&attempts_log, |path| path.contains("/manifest/"));
        let snapshots = counts_by_path(&attempts_log, |path| path.contains("/snapshot/"));
        assert_eq!(data.len(), 1, "{extra:?}: {attempts_log:?}");
        assert_eq!(manifests.len(), 1, "{extra:?}: {attempts_log:?}");
        for (path, count) in data.iter().chain(manifests.iter()) {
            assert_eq!(*count, 1, "{extra:?}: retries rewrote {path}");
        }
        assert_eq!(
            snapshots.len(),
            attempts,
            "{extra:?}: one fresh Snapshot per attempt, {attempts_log:?}"
        );
        assert!(snapshots.values().all(|count| *count == 1));

        fixture.meta.set(FAULT_OFF);
        assert_eq!(head(&fixture.engine, fixture.table).await, before);
        assert!(ids(&fixture.engine, "T").await.is_empty());
    }
}

/// 存储设计 §5.5 缺口 B：表头批次在 apply 前失败。提交只尝试一次、不重试，
/// 返回可重试的后端错误；表头不动，数据不可见。
#[tokio::test(flavor = "multi_thread")]
async fn meta_batch_failing_before_apply_leaves_head_unchanged() {
    let fixture = fault_fixture("fail-before-apply", "").await;
    let before = head(&fixture.engine, fixture.table).await;
    fixture.meta.set(FAULT_FAIL_BEFORE_APPLY);

    let error = exec(&fixture.engine, "INSERT INTO T VALUES (1)")
        .await
        .expect_err("the table-head batch fails before apply");
    assert!(error.retryable(), "{error}");
    assert_eq!(fixture.meta.head_batches(), 1);

    fixture.meta.set(FAULT_OFF);
    assert_eq!(head(&fixture.engine, fixture.table).await, before);
    assert!(ids(&fixture.engine, "T").await.is_empty());
    sql(&fixture.engine, "INSERT INTO T VALUES (2)").await;
    assert_eq!(ids(&fixture.engine, "T").await, vec![2]);
}

/// 存储设计 §5.5「提交结果不明时的回读」（#103）：表头批次实际已生效，但
/// MetaStore 返回 OutcomeUnknown。提交器在表级提交锁内回读表头，等于本轮新值
/// 即按已生效处理：不重放批次，INSERT 成功返回，事务记录为 VISIBLE，表头前进
/// 一版，写入可见，重开后仍可见。
#[tokio::test(flavor = "multi_thread")]
async fn meta_batch_outcome_unknown_after_apply_commits_visible() {
    let fixture = fault_fixture("unknown-after-apply", "").await;
    let before = head(&fixture.engine, fixture.table).await;
    fixture.meta.set(FAULT_UNKNOWN_AFTER_APPLY);

    let rows = sql(&fixture.engine, "INSERT INTO T VALUES (1)").await;
    assert_eq!(rows, vec![vec!["1".to_owned()]]);
    assert_eq!(
        fixture.meta.head_batches(),
        1,
        "OutcomeUnknown is resolved by re-reading the head, not by replaying"
    );

    fixture.meta.set(FAULT_OFF);
    let after = head(&fixture.engine, fixture.table).await;
    assert_eq!(after.version.0, before.version.0 + 1, "the batch applied");
    assert_eq!(after.data_epoch, before.data_epoch);
    assert_eq!(ids(&fixture.engine, "T").await, vec![1]);
    assert_eq!(
        txn_states(&fixture.engine).await,
        vec!["VISIBLE".to_owned()]
    );

    let config = Config::load_path(&fixture._dir.config("")).unwrap();
    let reopened = ferrolap_server::open_columnar_engine(
        &config,
        fixture.meta.clone(),
        fixture.objects.clone() as Arc<dyn ObjectStore>,
    )
    .unwrap();
    assert_eq!(ids(&reopened, "T").await, vec![1]);
}

/// 全部事务记录的状态，按事务编号排序。
async fn txn_states(engine: &Engine) -> Vec<String> {
    let page = engine
        .metadata_store()
        .list(
            KeyRange::prefix(b"x/txn/"),
            1024,
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap();
    page.pairs
        .iter()
        .map(|(_, value)| {
            let record = std::str::from_utf8(value).unwrap();
            ["PREPARE", "PREPARED", "VISIBLE", "ABORTED"]
                .into_iter()
                .find(|state| record.contains(&format!(r#""state":"{state}""#)))
                .unwrap_or_else(|| panic!("unknown transaction state: {record}"))
                .to_owned()
        })
        .collect()
}

/// 存储设计 §5.5「提交结果不明时的回读」（#103）：MetaStore 未应用批次就返回
/// OutcomeUnknown（例如 redb 先行的租约回收提交失败）。回读表头仍等于旧值，
/// 判定未生效：INSERT 返回可重试的 Internal（不是 Conflict），提交不重试，
/// 表头不动，事务被 abort；随后同一语句再执行恰好写入一次。
#[tokio::test(flavor = "multi_thread")]
async fn meta_batch_outcome_unknown_before_apply_is_retryable() {
    let fixture = fault_fixture("unknown-before-apply", "").await;
    let before = head(&fixture.engine, fixture.table).await;
    fixture.meta.set(FAULT_UNKNOWN_BEFORE_APPLY);

    let error = exec(&fixture.engine, "INSERT INTO T VALUES (1)")
        .await
        .expect_err("the table-head batch did not apply");
    assert_eq!(error.kind(), &ErrorKind::Internal, "{error}");
    assert!(error.retryable(), "{error}");
    assert!(error.message().contains("未生效"), "{error}");
    assert_eq!(
        fixture.meta.head_batches(),
        1,
        "not retried within the commit"
    );

    fixture.meta.set(FAULT_OFF);
    assert_eq!(head(&fixture.engine, fixture.table).await, before);
    assert!(ids(&fixture.engine, "T").await.is_empty());
    assert_eq!(
        txn_states(&fixture.engine).await,
        vec!["ABORTED".to_owned()]
    );

    sql(&fixture.engine, "INSERT INTO T VALUES (1)").await;
    assert_eq!(ids(&fixture.engine, "T").await, vec![1]);
    assert_eq!(
        head(&fixture.engine, fixture.table).await.version.0,
        before.version.0 + 1
    );
}
