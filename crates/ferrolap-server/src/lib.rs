//! Process assembly.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.1 and §9 (M0).
//! `ferrolapd` 读取配置、拒绝若干非法启动，组装协议前端与引擎，打印版本。
//! [`run_with`] 在组装与启动恢复完成后返回。长期协议监听由 [`Server::listen`]
//! 在专用运行时上启动，经 [`Server::close`] 发出停止接受信号并 join。
//! 带 `data_dir` 的启动路径在恢复阶段拉起 S4 GC（staging / 按表+DROP /
//! 无主前缀）与 S5a Manifest 合并后台循环（以及数据 Compaction，受
//! `[storage.compaction]` 控制）；[`Server::close`] 经 [`Engine::shut_down`]
//! 取消并 join 这些后台任务后再关对象存储与 MetaStore、释放 `LOCK`。
//! 独立试用仍可用 [`start_mysql`] 与
//! [`ferrolap_protocol_mysql::MysqlServer::shutdown`]。开启配置项 `[postgres]`
//! 是启动错误。
//!
//! M4 Q7 / S1-AB：带配置文件（即带 `data_dir`）启动时，引擎经 `MultiFormat`
//! 同时挂载列存（`ColumnarFormat`，`DUPLICATE KEY` 查询经 `build_parquet_exec`
//! 直接读 Parquet）与行存（`RowFormat`，`PRIMARY KEY` / `UNIQUE KEY`），并按
//! `[storage] backend` 构造的对象存储。省略该键时使用 memory，
//! [`run_with`]`(None)` 与 [`Engine::open`] 也走 memory 路径。
//! `ferrolapd` 省略后端启动时会提示数据仅存于内存，进程退出即丢失。

#![deny(missing_docs)]

pub mod cluster;

use std::cell::Cell;
use std::error::Error as _;
use std::fmt;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;

use ferrolap_catalog::MetaStore;
use ferrolap_common::{Config, Error, Result};
use ferrolap_meta_local::{DataDirLock, RedbMetaStore};
use ferrolap_protocol::{ProtocolFrontend, QueryBackend, ShutdownSignal};
use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::{Engine, EngineStorage, ParquetScan};
use ferrolap_storage_api::MultiFormat;
use ferrolap_storage_api::{
    MetaStoreKind, ObjectStoreClose, bind_object_store, build_object_store_binding_for,
    probe_backend,
};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteOptions, build_parquet_exec};
use ferrolap_storage_row::{RowFormat, RowInsertUniqueCommitter};
use object_store::ObjectStore;

thread_local! {
    /// 当前线程若属于某次监听专用运行时，则为对应世代号；否则为 0。
    static LISTENER_EPOCH: Cell<u64> = const { Cell::new(0) };
}

/// 已组装的引擎及其数据目录锁，须经 [`Server::close`] 显式关闭。
///
/// 显式关闭顺序（架构师 M4 Q7 定案第 1 条，2026-11-28 按方案 C 补定）：
/// 1. 发出停止接受信号，并 join 监听专用运行时（取消在途连接，等待连接
///    任务与协议侧 `close_session` 退出）；
/// 2. 经 `CancellationToken` 取消剩余会话，并逐个 `close_session`（同 M5 Q12）；
/// 3. 关闭引擎：取消并 join 全部后台任务（begin、publish、cleanup，以及后续的
///    GC、Manifest 合并、快照过期）；
/// 4. 调用对象存储的 `close()`（幂等，完成 flush / fsync 并等待在途写入）；
/// 5. 关闭 MetaStore 栅栏；
/// 6. 最后释放 `LOCK`。
///
/// 协议监听由本结构持有，须跑在独立于调用方的专用运行时上（与引擎后台任务
/// 相同，不是阶段 3 弹性）。同步 [`Self::close`] 第一步发出停止接受信号，
/// 并 join 该运行时。禁止在监听专用运行时上调用同步 [`Self::close`]。
/// `ferrolapd` 经 [`run_with`] 完成组装与恢复（含 GC / Manifest 合并后台）；协议监听经 [`Self::listen`] 接入，关闭时与后台任务一并经本方法汇合。
///
/// [`Drop`] 只做兜底：只发停止信号，不 join，取消在途会话、拒绝新写入，
/// 但不做阻塞 I/O，也不在显式 `close` 之前释放 `LOCK`。未调用 `close`
/// 就析构时，目录锁会保持到进程退出，以便调用方在同一进程内再次打开
/// 同一 `data_dir` 之前必须先 [`Server::close`]。
pub struct Server {
    engine: Option<Arc<Engine>>,
    metadata: Mutex<Option<Arc<RedbMetaStore>>>,
    store_close: Mutex<Option<Arc<dyn ObjectStoreClose>>>,
    listener: Mutex<Option<ProtocolListener>>,
    data_dir_lock: Mutex<Option<DataDirLock>>,
    close: CloseGate,
    /// 已登记监听的世代号；无监听或已汇合后为 0。用原子量避免与关闭门闩抢锁。
    listener_epoch: AtomicU64,
}

/// 协调显式关闭与监听挂载：并发 `close()` 会等到第一次关闭完成；
/// 关闭开始后不再挂载协议监听。
struct CloseGate {
    state: Mutex<CloseState>,
    cv: Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseState {
    Open,
    Closing,
    Closed,
}

impl CloseGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(CloseState::Open),
            cv: Condvar::new(),
        }
    }

    /// 若已关闭返回 `Already`；若正在关闭则等待完成后返回 `Already`；
    /// 否则把状态置为正在关闭并返回 `First`。
    fn begin(&self) -> CloseTurn {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match *state {
                CloseState::Closed => return CloseTurn::Already,
                CloseState::Closing => {
                    state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                }
                CloseState::Open => {
                    *state = CloseState::Closing;
                    return CloseTurn::First;
                }
            }
        }
    }

    fn finish(&self) {
        *self.state.lock().unwrap_or_else(PoisonError::into_inner) = CloseState::Closed;
        self.cv.notify_all();
    }

    fn is_closed(&self) -> bool {
        matches!(
            *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            CloseState::Closed
        )
    }

    /// Drop 时若另一线程正在 `close()`，等到它完成（这次等待属于显式关闭，
    /// 不是兜底路径上的阻塞 I/O）。
    fn wait_if_closing(&self) -> CloseState {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while *state == CloseState::Closing {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        *state
    }
}

enum CloseTurn {
    First,
    Already,
}

fn take_mutex<T>(mutex: &Mutex<Option<T>>) -> Option<T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner).take()
}

impl Deref for Server {
    type Target = Engine;

    fn deref(&self) -> &Self::Target {
        self.engine
            .as_deref()
            .expect("server engine is present until drop")
    }
}

impl Server {
    /// 按定案顺序显式关闭。可重复调用；并发调用会等到第一次关闭完成。
    pub fn close(&self) {
        if self.on_listener_runtime() {
            // 禁止在进入关闭状态或等待其它关闭之前就在监听运行时上调用，
            // 以免与正在汇合的 close 互相等待，或留下 Closing 无法结束。
            panic!("禁止在监听专用运行时上调用同步 close");
        }
        if matches!(self.close.begin(), CloseTurn::Already) {
            return;
        }
        if let Some(listener) = take_mutex(&self.listener) {
            listener.shutdown_and_join();
            self.listener_epoch.store(0, Ordering::SeqCst);
        }
        self.engine
            .as_deref()
            .expect("server engine")
            .close_all_sessions();
        // #102：与监听汇合后，取消并 join GC / Manifest 合并 / Compaction 等后台任务。
        eprintln!("ferrolapd: 正在停止引擎后台任务（GC、Manifest 合并、Compaction）");
        self.engine.as_deref().expect("server engine").shut_down();
        eprintln!("ferrolapd: 引擎后台任务已停止");
        if let Some(close) = take_mutex(&self.store_close) {
            close.close();
        }
        if let Some(metadata) = take_mutex(&self.metadata) {
            metadata.close();
        }
        drop(take_mutex(&self.data_dir_lock));
        self.close.finish();
    }

    /// 在监听专用运行时上绑定地址并开始接受连接；绑定完成后返回实际地址。
    ///
    /// 监听与调用方运行时隔离，因此同步 [`Self::close`] 在调用方
    /// current-thread runtime 上也能发出停止接受信号并 join 该运行时。
    /// 关闭开始后再次调用会立刻失败，不会留下仍在接受的监听。已有监听时
    /// 再次调用会在启动新运行时之前返回错误。
    pub fn listen(&self, config: &Config) -> Result<SocketAddr> {
        if !config.mysql.enabled {
            return Err(Error::unsupported(
                "mysql frontend is disabled; refusing to listen",
            ));
        }
        let listen = config.validate()?;
        self.check_listen_address(listen)?;
        let frontend = MysqlFrontend::with_connection_limit(
            config.mysql.server_version.clone(),
            config.mysql.max_connections,
        )?;
        let addr = SocketAddr::new(listen, config.mysql.port);
        let engine = Arc::clone(
            self.engine
                .as_ref()
                .expect("server engine is present until drop"),
        );

        // 从检查到登记一直持有关闭门闩，避免 close 在套接字已开始接受
        // 但句柄尚未登记时释放 LOCK，也避免两次 listen 同时拉起运行时。
        let gate = self
            .close
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !matches!(*gate, CloseState::Open) {
            return Err(Error::internal("server is closed"));
        }
        if self
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
        {
            return Err(Error::invalid_argument(
                "protocol listener already attached",
            ));
        }

        let started = start_listener_thread(frontend, addr, engine)?;
        let local_addr = started.local_addr;
        let epoch = started.epoch;
        *self.listener.lock().unwrap_or_else(PoisonError::into_inner) = Some(started);
        self.listener_epoch.store(epoch, Ordering::SeqCst);
        drop(gate);
        Ok(local_addr)
    }

    /// 引擎的共享句柄。
    pub fn engine_handle(&self) -> Arc<Engine> {
        Arc::clone(
            self.engine
                .as_ref()
                .expect("server engine is present until drop"),
        )
    }

    /// 已附接的监听地址；尚未 [`Self::listen`] 或已关闭时为 `None`。
    pub fn listener_addr(&self) -> Option<SocketAddr> {
        self.listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|listener| listener.local_addr)
    }

    /// 当前是否处于监听专用运行时（含其工作线程）。
    fn on_listener_runtime(&self) -> bool {
        let epoch = self.listener_epoch.load(Ordering::SeqCst);
        epoch != 0 && LISTENER_EPOCH.get() == epoch
    }

    /// 是否已经完成显式关闭（`LOCK` 已释放）。
    pub fn is_closed(&self) -> bool {
        self.close.is_closed()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        match self.close.wait_if_closing() {
            CloseState::Closed => {
                // 显式 close 已经 join 后台任务并释放 LOCK，这里只回收引擎本身。
                // shut_down 幂等，此时应立即返回。
                drop(self.engine.take());
                return;
            }
            CloseState::Closing => unreachable!("wait_if_closing 只在 Open 或 Closed 时返回"),
            CloseState::Open => {}
        }
        // 兜底：先非阻塞地封住新的后台任务与清理提交，并拒绝对象存储与
        // 元数据上的新操作，再取消在途会话并停止监听。已准入的 I/O 可自行结束。
        // 不做阻塞 I/O，不释放 LOCK。
        if let Some(engine) = self.engine.as_ref() {
            engine.fence_background_work();
        }
        if let Some(close) = self
            .store_close
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            close.reject_new();
        }
        if let Some(metadata) = self
            .metadata
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            metadata.reject_new();
        }
        if let Some(engine) = self.engine.as_ref() {
            engine.close_all_sessions();
        }
        drop(take_mutex(&self.listener));
        if let Some(lock) = take_mutex(&self.data_dir_lock) {
            std::mem::forget(lock);
        }
        if let Some(metadata) = take_mutex(&self.metadata) {
            std::mem::forget(metadata);
        }
        drop(take_mutex(&self.store_close));
        // 泄漏引擎，避免 Drop 里 join 后台线程或做阻塞 I/O。
        if let Some(engine) = self.engine.take() {
            // 泄漏该 Arc，避免引擎析构时 join 后台线程或做阻塞 I/O。
            std::mem::forget(engine);
        }
    }
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("executor", &self.executor_name())
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// 协议监听专用运行时。`shutdown_and_join` 发出停止接受信号并等待连接任务
/// 与协议侧 `close_session` 退出；[`Drop`] 只发停止信号，不 join。
struct ProtocolListener {
    thread: Option<thread::JoinHandle<()>>,
    shutdown: ShutdownSignal,
    epoch: u64,
    local_addr: SocketAddr,
}

impl ProtocolListener {
    fn shutdown_and_join(mut self) {
        self.shutdown.request();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for ProtocolListener {
    fn drop(&mut self) {
        self.shutdown.request();
        // 不 join，让工作线程自行退出；句柄丢弃后线程被分离。
        let _ = self.thread.take();
    }
}

fn next_listener_epoch() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    loop {
        let epoch = NEXT.fetch_add(1, Ordering::Relaxed);
        if epoch != 0 {
            return epoch;
        }
    }
}

fn start_listener_thread(
    frontend: MysqlFrontend,
    addr: SocketAddr,
    engine: Arc<Engine>,
) -> Result<ProtocolListener> {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let epoch = next_listener_epoch();
    let thread = thread::Builder::new()
        .name("ferrolap-listener".to_owned())
        .spawn(move || run_listener(frontend, addr, engine, stop, epoch, started_tx, ready_tx))
        .map_err(|err| Error::internal(format!("listener thread: {err}")))?;

    match started_rx.recv() {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            let _ = thread.join();
            return Err(error);
        }
        Err(_) => {
            let _ = thread.join();
            return Err(Error::internal("listener runtime did not start"));
        }
    };
    let local_addr = match ready_rx.recv() {
        Ok(Ok(addr)) => addr,
        Ok(Err(error)) => {
            shutdown.request();
            let _ = thread.join();
            return Err(error);
        }
        Err(_) => {
            shutdown.request();
            let _ = thread.join();
            return Err(Error::internal("listener did not report listen address"));
        }
    };
    Ok(ProtocolListener {
        thread: Some(thread),
        shutdown,
        epoch,
        local_addr,
    })
}

fn run_listener(
    frontend: MysqlFrontend,
    addr: SocketAddr,
    engine: Arc<Engine>,
    stop: ShutdownSignal,
    epoch: u64,
    started_tx: std::sync::mpsc::Sender<Result<()>>,
    ready_tx: std::sync::mpsc::Sender<Result<SocketAddr>>,
) {
    LISTENER_EPOCH.set(epoch);
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("ferrolap-listener-worker")
        .enable_all()
        .on_thread_start(move || LISTENER_EPOCH.set(epoch))
        .on_thread_stop(|| LISTENER_EPOCH.set(0))
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            LISTENER_EPOCH.set(0);
            let _ = started_tx.send(Err(Error::internal(format!("listener runtime: {err}"))));
            return;
        }
    };
    if started_tx.send(Ok(())).is_err() {
        LISTENER_EPOCH.set(0);
        return;
    }
    let backend: Arc<dyn QueryBackend> = engine;
    runtime.block_on(async move {
        match frontend.start(addr, backend).await {
            Ok(server) => {
                let _ = ready_tx.send(Ok(server.local_addr()));
                stop.cancelled().await;
                // 取消在途连接，等待连接任务与协议侧 close_session 退出。
                // 不得在此调用 Server::close。
                let _ = server.shutdown().await;
            }
            Err(error) => {
                let _ = ready_tx.send(Err(error));
            }
        }
    });
    LISTENER_EPOCH.set(0);
}

fn warn_implicit_memory_backend() {
    eprintln!("WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失");
}

/// 组装进程骨架；若提供配置文件则先校验。
///
/// 带配置文件时会占用 `<data_dir>/LOCK`，打开持久元数据存储并做启动恢复
/// 后返回。本函数阻塞当前线程，异步调用方应放到阻塞线程上执行。返回的
/// [`Server`] 可解引用为 [`Engine`]。持久路径请先调用 [`Server::close`]
/// 再释放，见 [`Server`] 的关闭顺序。
pub fn run_with(config: Option<&Path>) -> Result<Arc<Server>> {
    run_with_ops(config, Arc::new(ferrolap_common::OpsMetrics::new()))
}

/// 与 [`run_with`] 相同，并让引擎使用 `ops`。
///
/// `ferrolapd` 在打开 MetaStore 之前就把这份注册表交给 HTTP。
pub fn run_with_ops(
    config: Option<&Path>,
    ops: Arc<ferrolap_common::OpsMetrics>,
) -> Result<Arc<Server>> {
    match config {
        None => {
            println!("ferrolapd {}", env!("CARGO_PKG_VERSION"));
            Ok(Arc::new(Server {
                engine: Some(Arc::new(Engine::open())),
                metadata: Mutex::new(None),
                store_close: Mutex::new(None),
                listener: Mutex::new(None),
                data_dir_lock: Mutex::new(None),
                close: CloseGate::new(),
                listener_epoch: AtomicU64::new(0),
            }))
        }
        Some(path) => {
            let (loaded, backend_omitted) = Config::load_path_with_backend_omission(path)?;
            let listen = loaded.validate()?;
            let data_dir = Path::new(&loaded.storage.data_dir);
            let lock = DataDirLock::acquire(data_dir).map_err(|err| {
                match err
                    .source()
                    .and_then(|source| source.downcast_ref::<io::Error>())
                {
                    Some(source) if source.kind() == io::ErrorKind::WouldBlock => {
                        Error::conflict(err.to_string())
                    }
                    _ => Error::internal(err.to_string()),
                }
            })?;
            let meta_dir = data_dir.join("meta");
            fs::create_dir_all(&meta_dir).map_err(|err| {
                Error::internal(format!(
                    "create metadata directory {}: {err}",
                    meta_dir.display()
                ))
            })?;
            let metadata = Arc::new(
                RedbMetaStore::open(meta_dir.join("ferrolap.redb"))
                    .map_err(|err| Error::internal(err.to_string()))?,
            );
            let server = assemble_persistent(loaded, listen, lock, metadata, None, ops)?;
            if backend_omitted {
                warn_implicit_memory_backend();
            }
            Ok(server)
        }
    }
}

/// 用调用方提供的对象存储组装服务器。
///
/// 不属于产品 API；测试借此注入可观察、可阻塞对象写入的存储。注入的存储
/// 取代按 `[storage] backend` 构造的存储，引擎与 [`run_with`] 相同，经
/// `MultiFormat` 同时挂载列存与行存表格式。
#[doc(hidden)]
pub fn run_with_objects(config: &Path, objects: Arc<dyn ObjectStore>) -> Result<Arc<Server>> {
    let loaded = Config::load_path(config)?;
    let listen = loaded.validate()?;
    let data_dir = Path::new(&loaded.storage.data_dir);
    let lock = DataDirLock::acquire(data_dir).map_err(|err| {
        match err
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
        {
            Some(source) if source.kind() == io::ErrorKind::WouldBlock => {
                Error::conflict(err.to_string())
            }
            _ => Error::internal(err.to_string()),
        }
    })?;
    let meta_dir = data_dir.join("meta");
    fs::create_dir_all(&meta_dir).map_err(|err| {
        Error::internal(format!(
            "create metadata directory {}: {err}",
            meta_dir.display()
        ))
    })?;
    let metadata = Arc::new(
        RedbMetaStore::open(meta_dir.join("ferrolap.redb"))
            .map_err(|err| Error::internal(err.to_string()))?,
    );
    assemble_persistent(
        loaded,
        listen,
        lock,
        metadata,
        Some(objects),
        Arc::new(ferrolap_common::OpsMetrics::new()),
    )
}

fn assemble_persistent(
    loaded: Config,
    listen: impl fmt::Display,
    lock: DataDirLock,
    metadata: Arc<RedbMetaStore>,
    objects: Option<Arc<dyn ObjectStore>>,
    ops: Arc<ferrolap_common::OpsMetrics>,
) -> Result<Arc<Server>> {
    let binding = match objects {
        Some(objects) => bind_object_store(objects),
        None => {
            let binding = build_object_store_binding_for(MetaStoreKind::Durable, &loaded.storage)?;
            // S3：条件写探测不通过即拒绝启动（存储设计 §4.4）。
            block_on_startup("backend probe", probe_backend(&loaded.storage))?;
            binding
        }
    };
    let engine = open_columnar_engine_with_ops(&loaded, metadata.clone(), binding.store, ops)?;
    if let Some(staging) = binding.staging {
        engine.attach_staged_orphan_gc(staging);
    }
    recover(&engine)?;
    // #102：恢复后已拉起 S4 GC 与 Manifest 合并后台（间隔与开关见配置 / 设计口径）。
    // staging GC 仅在挂接了本地暂存清扫能力时启动；Manifest 合并受
    // `[storage.compaction].manifest_merge` 控制；按表/无主前缀 GC 初始间隔 24h。
    eprintln!(
        "ferrolapd: 后台维护已启动（staging/按表/无主前缀 GC 初始间隔 24h；manifest_merge={} max_manifests={}；compaction.enabled={}）",
        loaded.storage.compaction.manifest_merge,
        loaded.storage.compaction.max_manifests,
        loaded.storage.compaction.enabled
    );
    let frontends = build_frontends(&loaded, &engine)?;
    let names = frontends
        .iter()
        .map(|frontend| frontend.name())
        .collect::<Vec<_>>()
        .join(", ");
    println!("ferrolapd {}", env!("CARGO_PKG_VERSION"));
    println!("config ok ({names}); listen {listen}");
    Ok(Arc::new(Server {
        engine: Some(Arc::new(engine)),
        metadata: Mutex::new(Some(metadata)),
        store_close: Mutex::new(Some(binding.close)),
        listener: Mutex::new(None),
        data_dir_lock: Mutex::new(Some(lock)),
        close: CloseGate::new(),
        listener_epoch: AtomicU64::new(0),
    }))
}

/// 用 `MultiFormat`（列存 + 行存）组装引擎（M4 Q7 / S1-AB，`ferrolapd` 带
/// `data_dir` 时的生产路径）。
///
/// 列存与行存共用 `metadata` 和 `objects`，并共用引擎按
/// `[storage.cache] snapshot_cache_entries` 建的进程快照缓存；列存查询经
/// [`build_parquet_exec`] 直接读 Parquet，行存走 `TableReader` / 点查。
/// 写入参数用 [`ColumnarWriteOptions`] 的默认值；提交器为列存
/// `ColumnarCommitter`（内部 `MemCommitter`，行存 PendingCommit 同样可发布）
/// 外包一层 [`RowInsertUniqueCommitter`]：行存表的 INSERT 族提交在每次 CAS
/// 尝试读取表头后复检唯一键，并发 `INSERT` 同一主键时只有一方成功，另一方
/// 返回 `AlreadyExists(UniqueKey)`（1062 / 23000）；列存表与行存
/// UPSERT / UPDATE / DELETE 等提交不受影响。
/// 表头冲突重试次数取 `storage.commit_max_retries`。
/// 不做启动恢复，[`run_with`] 在组装后另行执行。
pub fn open_columnar_engine(
    config: &Config,
    metadata: Arc<dyn MetaStore>,
    objects: Arc<dyn ObjectStore>,
) -> Result<Engine> {
    open_columnar_engine_with_ops(
        config,
        metadata,
        objects,
        Arc::new(ferrolap_common::OpsMetrics::new()),
    )
}

fn open_columnar_engine_with_ops(
    config: &Config,
    metadata: Arc<dyn MetaStore>,
    objects: Arc<dyn ObjectStore>,
    ops: Arc<ferrolap_common::OpsMetrics>,
) -> Result<Engine> {
    let row_ops = Arc::clone(&ops);
    Engine::open_with_ops(
        config,
        metadata.clone(),
        objects.clone(),
        |cache| {
            let columnar = ColumnarFormat::with_snapshot_cache(Arc::clone(&cache))
                .with_meta(metadata.clone())
                .with_write_options(ColumnarWriteOptions::default());
            let columnar_committer = columnar
                .committer(objects.clone())?
                .with_max_retries(config.storage.commit_max_retries);
            // S1-F1：行存接入同一进程快照缓存，并与行存 INSERT 唯一键复检
            // 共用 serving 缓存（仅复用已解码的不可变 PkIndex 文件）。
            // S1-F4：行存 serving 缓存接入进程运维计数，指标随 /metrics 输出。
            let row_cache = ferrolap_storage_row::RowServingCache::new(Arc::clone(&cache))
                .with_ops_metrics(row_ops);
            let row = RowFormat::with_serving_cache(metadata.clone(), Arc::new(row_cache));
            let committer = RowInsertUniqueCommitter::with_serving_cache(
                Arc::new(columnar_committer),
                metadata,
                objects,
                row.serving_cache(),
            );
            Ok(EngineStorage {
                format: Arc::new(MultiFormat::new(Arc::new(columnar), Arc::new(row))),
                committer: Arc::new(committer),
                parquet_scan: Some(ParquetScan {
                    build: build_parquet_exec,
                }),
            })
        },
        ops,
    )
}

fn recover(engine: &Engine) -> Result<()> {
    block_on_startup("recovery", engine.recover_on_startup())
}

/// 在独立线程的临时运行时上执行启动期异步步骤。
///
/// run_with is synchronous and may also be called from a Tokio runtime. 运行时
/// 开启 IO 与计时器，S3 后端的请求需要二者。
fn block_on_startup<F>(step: &str, future: F) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send,
{
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .spawn_scoped(scope, || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|err| Error::internal(format!("create startup runtime: {err}")))?
                    .block_on(future)
            })
            .map_err(|err| Error::internal(format!("start {step} thread: {err}")))?
            .join()
            .map_err(|_| Error::internal(format!("startup {step} thread panicked")))?
    })
}

/// Validate the configuration and construct its enabled protocol frontends.
pub fn assemble_frontends(
    config: &Config,
    engine: Arc<Engine>,
) -> Result<Vec<Box<dyn ProtocolFrontend>>> {
    let listen = config.validate()?;
    engine.check_listen_address(listen)?;
    build_frontends(config, &engine)
}

fn build_frontends(config: &Config, engine: &Engine) -> Result<Vec<Box<dyn ProtocolFrontend>>> {
    let _ = engine.executor_name();
    let mut frontends: Vec<Box<dyn ProtocolFrontend>> = Vec::new();
    if config.mysql.enabled {
        frontends.push(Box::new(MysqlFrontend::with_connection_limit(
            config.mysql.server_version.clone(),
            config.mysql.max_connections,
        )?));
    }
    Ok(frontends)
}

/// Bind the MySQL port and return as soon as the socket is listening.
///
/// [`run_with`] does not call this. Stop the listener with
/// [`MysqlServer::shutdown`]. `config` is validated again here; a disabled
/// MySQL frontend is refused.
pub async fn start_mysql(config: &Config, engine: Arc<Engine>) -> Result<MysqlServer> {
    if !config.mysql.enabled {
        return Err(Error::unsupported(
            "mysql frontend is disabled; refusing to listen",
        ));
    }
    let listen = config.validate()?;
    // The engine may come from another configuration than `config`.
    engine.check_listen_address(listen)?;
    let frontend = MysqlFrontend::with_connection_limit(
        config.mysql.server_version.clone(),
        config.mysql.max_connections,
    )?;
    let backend: Arc<dyn QueryBackend> = engine;
    frontend
        .start(SocketAddr::new(listen, config.mysql.port), backend)
        .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use ferrolap_catalog::{BeginTxn, KeysType, Orientation, TableMeta, TxnKind};
    use ferrolap_common::{ColumnId, Config, DbId, ErrorKind, TableId};
    use ferrolap_protocol_mysql::map_error_kind;
    use ferrolap_session::Engine;
    use ferrolap_storage_api::ensure_phase0_write;

    #[test]
    fn unimplemented_pk_write_maps_to_mysql_1235() {
        let table = TableMeta {
            keys_type: KeysType::DupKeys,
            primary_key: vec![ColumnId(1)],
            orientation: Orientation::Column,
            ..TableMeta::duplicate_column(TableId(1), DbId(8), "t", Vec::new())
        };
        let err = ensure_phase0_write(&table).unwrap_err();
        let mapped = map_error_kind(err.kind());
        assert_eq!(mapped.errno, 1235);
        assert_eq!(mapped.sqlstate, "42000");
        assert_ne!(mapped.errno, 1062);
        assert_ne!(
            err.kind(),
            &ErrorKind::AlreadyExists(ferrolap_common::AlreadyExistsTarget::UniqueKey)
        );
    }

    #[test]
    fn invalid_argument_maps_to_mysql_1210_hy000() {
        let mut config = Config::default();
        config.server.listen_host = "localhost".to_owned();
        let err = config.validate().unwrap_err();
        let mapped = map_error_kind(err.kind());
        assert_eq!(mapped.errno, 1210);
        assert_eq!(mapped.sqlstate, "HY000");
    }

    #[test]
    fn empty_transaction_label_maps_to_mysql_1210_hy000() {
        let req = BeginTxn {
            db: DbId(1),
            tables: vec![TableId(1)],
            kind: TxnKind::Insert,
            label: Some(String::new()),
            timeout: Duration::from_secs(1),
            ext: Default::default(),
        };
        let err = req.validate().unwrap_err();
        let mapped = map_error_kind(err.kind());
        assert_eq!(mapped.errno, 1210);
        assert_eq!(mapped.sqlstate, "HY000");
    }

    #[tokio::test]
    async fn start_mysql_returns_before_shutdown() {
        let mut config = Config::default();
        config.mysql.port = 0;
        let server = super::start_mysql(&config, Arc::new(Engine::open()))
            .await
            .unwrap();
        assert_ne!(server.local_addr().port(), 0);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn start_mysql_checks_the_engine_accounts_not_only_the_config() {
        // The config has a root password and listens widely; the engine was
        // built from defaults and still has the implicit empty-password root.
        let config = Config::load_str(
            "[server]\nlisten_host = \"0.0.0.0\"\n[mysql]\nport = 0\n[[auth.users]]\nname = \"root\"\npassword_sha1 = \"*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19\"\n",
        )
        .unwrap();
        config.validate().unwrap();
        let err = super::start_mysql(&config, Arc::new(Engine::open()))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::AccessDenied);
        assert!(err.message().contains("empty password"));
        let err = super::assemble_frontends(&config, Arc::new(Engine::open()))
            .err()
            .unwrap();
        assert_eq!(err.kind(), &ErrorKind::AccessDenied);
        // An engine built from the same config may listen widely.
        let engine = Arc::new(Engine::open_with_config(&config).unwrap());
        assert!(super::assemble_frontends(&config, engine.clone()).is_ok());
        engine
            .check_listen_address("0.0.0.0".parse().unwrap())
            .unwrap();
    }

    #[tokio::test]
    async fn disabled_mysql_refuses_to_listen() {
        let mut config = Config::default();
        config.mysql.enabled = false;
        let err = super::start_mysql(&config, Arc::new(Engine::open()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("disabled"));
    }
}
