//! Process assembly.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.1 and §9 (M0).
//! `ferrolapd` reads config, refuses a few illegal startups, builds protocol
//! frontends as trait objects, prints its version, and exits. [`run_with`]
//! returns as soon as that assembly finishes. MySQL listening is
//! [`start_mysql`] and [`ferrolap_protocol_mysql::MysqlServer::shutdown`], not
//! part of `run_with`. PostgreSQL is not a crate; `[postgres] enabled = true`
//! is a startup error.
//!
//! M4 Q7：带配置文件（即带 `data_dir`）启动时，引擎使用列存表格式
//! （`ColumnarFormat`，查询经 `build_parquet_exec` 直接读 Parquet）和按
//! `[storage] backend` 构造的对象存储（默认仍为 memory）。不带配置文件的
//! [`run_with`]`(None)` 与 [`Engine::open`] 仍是 memory 路径。

#![deny(missing_docs)]

use std::error::Error as _;
use std::fmt;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;

use ferrolap_catalog::MetaStore;
use ferrolap_common::{Config, Error, Result};
use ferrolap_meta_local::{DataDirLock, RedbMetaStore};
use ferrolap_protocol::{ProtocolFrontend, QueryBackend};
use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::{Engine, EngineStorage, ParquetScan};
use ferrolap_storage_api::{MetaStoreKind, build_object_store_for};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteConfig, build_parquet_exec};
use object_store::ObjectStore;

/// Owns the assembled engine and holds its data directory lock until shutdown.
///
/// Dropping a server releases resources in this order: the engine (which
/// cancels its background tasks and drains queued cleanup), then the metadata
/// store fence (which waits for operations already running and refuses later
/// ones), then `<data_dir>/LOCK`. Nothing from this server writes metadata or
/// object storage after the lock is released.
pub struct Server {
    engine: Option<Engine>,
    metadata: Option<Arc<RedbMetaStore>>,
    _data_dir_lock: Option<DataDirLock>,
}

impl Deref for Server {
    type Target = Engine;

    fn deref(&self) -> &Self::Target {
        self.engine
            .as_ref()
            .expect("server engine is present until drop")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        drop(self.engine.take());
        if let Some(metadata) = self.metadata.take() {
            metadata.close();
        }
        // `_data_dir_lock` is released after this body returns.
    }
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("executor", &self.executor_name())
            .field("data_dir_lock", &self._data_dir_lock)
            .finish()
    }
}

/// Assemble the process scaffold and validate a configuration file if supplied.
///
/// With a configuration file this holds `<data_dir>/LOCK`, opens the redb
/// metadata store and runs startup recovery before returning. The call blocks
/// the current thread, so async callers should run it on a blocking thread.
/// The returned [`Server`] dereferences to the [`Engine`] (earlier versions
/// returned `Arc<Engine>`); see [`Server`] for the order in which dropping it
/// releases the engine, the metadata store and the lock.
pub fn run_with(config: Option<&Path>) -> Result<Arc<Server>> {
    match config {
        None => {
            println!("ferrolapd {}", env!("CARGO_PKG_VERSION"));
            Ok(Arc::new(Server {
                engine: Some(Engine::open()),
                metadata: None,
                _data_dir_lock: None,
            }))
        }
        Some(path) => {
            let loaded = Config::load_path(path)?;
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
            assemble_persistent(loaded, listen, lock, metadata, None)
        }
    }
}

/// Assemble a server with a caller-supplied object store.
///
/// Hidden from the product API; tests inject a store that can observe and
/// hold object writes. The supplied store replaces the one built from
/// `[storage] backend`; the engine still uses the columnar format.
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
    assemble_persistent(loaded, listen, lock, metadata, Some(objects))
}

fn assemble_persistent(
    loaded: Config,
    listen: impl fmt::Display,
    lock: DataDirLock,
    metadata: Arc<RedbMetaStore>,
    objects: Option<Arc<dyn ObjectStore>>,
) -> Result<Arc<Server>> {
    let objects = match objects {
        Some(objects) => objects,
        None => build_object_store_for(MetaStoreKind::Durable, &loaded.storage)?,
    };
    let engine = open_columnar_engine(&loaded, metadata.clone(), objects)?;
    recover(&engine)?;
    let frontends = build_frontends(&loaded, &engine)?;
    let names = frontends
        .iter()
        .map(|frontend| frontend.name())
        .collect::<Vec<_>>()
        .join(", ");
    println!("ferrolapd {}", env!("CARGO_PKG_VERSION"));
    println!("config ok ({names}); listen {listen}");
    Ok(Arc::new(Server {
        engine: Some(engine),
        metadata: Some(metadata),
        _data_dir_lock: Some(lock),
    }))
}

/// 用列存表格式组装引擎（M4 Q7，`ferrolapd` 带 `data_dir` 时的生产路径）。
///
/// 表格式与提交器共用 `metadata` 和 `objects`，并共用引擎按
/// `[storage.cache] snapshot_cache_entries` 建的进程快照缓存；查询经
/// [`build_parquet_exec`] 直接读 Parquet 数据文件，Parquet 元数据缓存是执行器
/// `RuntimeEnv` 中的那一个。写入参数用 [`ColumnarWriteConfig`] 的默认值。
/// 不做启动恢复，[`run_with`] 在组装后另行执行。
pub fn open_columnar_engine(
    config: &Config,
    metadata: Arc<dyn MetaStore>,
    objects: Arc<dyn ObjectStore>,
) -> Result<Engine> {
    Engine::open_with_storage(config, metadata.clone(), objects.clone(), |cache| {
        let format = ColumnarFormat::with_snapshot_cache(cache)
            .with_meta(metadata)
            .with_write_config(ColumnarWriteConfig::default());
        let committer = format.committer(objects)?;
        Ok(EngineStorage {
            format: Arc::new(format),
            committer: Arc::new(committer),
            parquet_scan: Some(ParquetScan {
                build: build_parquet_exec,
            }),
        })
    })
}

fn recover(engine: &Engine) -> Result<()> {
    // run_with is synchronous and may also be called from a Tokio runtime.
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .spawn_scoped(scope, || {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .map_err(|err| Error::internal(format!("create startup runtime: {err}")))?
                    .block_on(engine.recover_on_startup())
            })
            .map_err(|err| Error::internal(format!("start recovery thread: {err}")))?
            .join()
            .map_err(|_| Error::internal("startup recovery thread panicked"))?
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
        frontends.push(Box::new(MysqlFrontend::with_server_version(
            config.mysql.server_version.clone(),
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
    let frontend = MysqlFrontend::with_server_version(config.mysql.server_version.clone())?;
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
