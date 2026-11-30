use std::path::PathBuf;
use std::sync::Arc;

use ferrolap_common::{Error, Result, StorageBackend, StorageConfig, StorageS3Config};
use object_store::path::Path;
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, memory::InMemory,
};

use crate::s3::{Credentials, S3Settings, S3Store};
use crate::{DurableLocalFileSystem, ObjectStoreBinding, bind_object_store};

/// Whether the metadata store keeps its state in process memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetaStoreKind {
    /// In-process metadata such as `MemMetaStore`. Requires memory object storage.
    Memory,
    /// Metadata outside process memory. Pairing validation is deferred beyond M1.
    Durable,
}

/// Builds the configured object store.
///
/// Clone the returned [`Arc`] to share the same instance between the table
/// format (writes) and DataFusion's `RuntimeEnv` (reads).
///
/// `memory` keeps objects in process memory; they are lost when the process
/// exits. `local` opens [`DurableLocalFileSystem`] at `<data_dir>/storage`.
/// `s3` builds [`S3Store`] from `[storage.s3]` and the `AWS_ACCESS_KEY_ID` /
/// `AWS_SECRET_ACCESS_KEY` environment variables (storage design §4.2); call
/// [`probe_backend`] before serving.
pub fn build_object_store(cfg: &StorageConfig) -> Result<Arc<dyn ObjectStore>> {
    Ok(build_object_store_binding(cfg)?.store)
}

/// 按配置构造对象存储，并返回对应的关闭栅栏。
///
/// `memory` 与 `s3` 会包一层 [`crate::FencedObjectStore`]，使 `close()` 等待在途
/// 操作；S3 不产生暂存文件，`staging` 为 `None`。`local` 的关闭栅栏就是
/// [`DurableLocalFileSystem::close`]。构造 S3 后端不发请求，条件写探测见
/// [`probe_backend`]。
pub fn build_object_store_binding(cfg: &StorageConfig) -> Result<ObjectStoreBinding> {
    match cfg.backend {
        StorageBackend::Memory => Ok(bind_object_store(Arc::new(InMemory::new()))),
        StorageBackend::Local => {
            let root = PathBuf::from(&cfg.data_dir).join("storage");
            let store = Arc::new(DurableLocalFileSystem::open(root)?);
            Ok(ObjectStoreBinding {
                store: Arc::clone(&store) as Arc<dyn ObjectStore>,
                close: Arc::clone(&store) as Arc<dyn crate::ObjectStoreClose>,
                staging: Some(store),
            })
        }
        StorageBackend::S3 => {
            let settings = cfg.s3.as_ref().ok_or_else(|| {
                Error::invalid_argument("storage.backend = \"s3\" requires a [storage.s3] section")
            })?;
            let credentials = Credentials::from_env().ok_or_else(|| {
                Error::invalid_argument(
                    "storage.backend = \"s3\" requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the environment",
                )
            })?;
            build_s3_binding(settings, credentials)
        }
    }
}

fn build_s3_binding(
    settings: &StorageS3Config,
    credentials: Credentials,
) -> Result<ObjectStoreBinding> {
    let store = S3Store::new(
        &S3Settings {
            endpoint: settings.endpoint.clone(),
            bucket: settings.bucket.clone(),
            prefix: settings.prefix.clone(),
            region: settings.region.clone(),
            allow_http: settings.allow_http,
        },
        credentials,
    )?;
    Ok(bind_object_store(Arc::new(store)))
}

/// 启动探测：确认后端满足条件写语义（存储设计 §4.4）。`memory` / `local`
/// 无需探测；`s3` 见 [`probe_conditional_create`]。
pub async fn probe_backend(cfg: &StorageConfig, store: &dyn ObjectStore) -> Result<()> {
    match cfg.backend {
        StorageBackend::Memory | StorageBackend::Local => Ok(()),
        StorageBackend::S3 => probe_conditional_create(store).await,
    }
}

/// 在 `_ferrolap/probe/<uuidv7>`（相对存储前缀）上探测只创建写：首次 Create 须
/// 成功，再次 Create 须得到 `AlreadyExists`，随后删除探测对象。不符或请求失败
/// 都以 Unsupported 返回，调用方据此拒绝启动。
pub async fn probe_conditional_create(store: &dyn ObjectStore) -> Result<()> {
    let path = Path::from(format!("_ferrolap/probe/{}", uuid::Uuid::now_v7()));
    let create = || PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    let refuse = |detail: String| {
        Error::unsupported(format!(
            "object store conditional write probe at {path} failed: {detail}"
        ))
    };
    store
        .put_opts(&path, PutPayload::from_static(b"probe-1"), create())
        .await
        .map_err(|e| refuse(format!("first Create: {e}")))?;
    // 第二次用不同字节：即使客户端走了结果不明后的回读，也不会把它当成同一次写。
    let second = store
        .put_opts(&path, PutPayload::from_static(b"probe-2"), create())
        .await;
    let cleanup = store.delete(&path).await;
    match second {
        Err(object_store::Error::AlreadyExists { .. }) => {}
        Ok(_) => {
            return Err(refuse(
                "second Create on an existing object succeeded (If-None-Match ignored)".to_owned(),
            ));
        }
        Err(e) => return Err(refuse(format!("second Create: {e}"))),
    }
    cleanup.map_err(|e| refuse(format!("deleting the probe object: {e}")))
}

/// Checks metadata and object-store pairing, then builds the configured object store.
///
/// Pairing errors take precedence over backend availability errors.
pub fn build_object_store_for(
    meta: MetaStoreKind,
    cfg: &StorageConfig,
) -> Result<Arc<dyn ObjectStore>> {
    Ok(build_object_store_binding_for(meta, cfg)?.store)
}

/// 与 [`build_object_store_for`] 相同，同时返回关闭栅栏。
pub fn build_object_store_binding_for(
    meta: MetaStoreKind,
    cfg: &StorageConfig,
) -> Result<ObjectStoreBinding> {
    check_meta_object_store_pairing(meta, cfg.backend)?;
    build_object_store_binding(cfg)
}

/// Checks the M1 pairing rule before constructing an object store.
///
/// `MemMetaStore` may only use the `memory` backend because both stores lose
/// their data when the process exits. Other pairings with in-process metadata
/// return `InvalidArgument`. M1 defers validation for [`MetaStoreKind::Durable`].
/// `Ok(())` only means the pairing passes the M1 in-memory rule. Backend
/// availability and metadata persistence are outside the scope of this check.
pub fn check_meta_object_store_pairing(meta: MetaStoreKind, backend: StorageBackend) -> Result<()> {
    if meta == MetaStoreKind::Memory && backend != StorageBackend::Memory {
        return Err(Error::invalid_argument(
            "MemMetaStore can only be paired with the memory object store",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path as FsPath, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    use ferrolap_common::{Config, ErrorKind};
    use object_store::{ObjectStoreExt, path::Path};

    use super::*;

    struct ScratchDir(PathBuf);

    impl ScratchDir {
        fn path(&self) -> &FsPath {
            &self.0
        }
    }

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn scratch_dir(tag: &str) -> ScratchDir {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("ferrolap-q3-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        ScratchDir(path)
    }

    #[tokio::test]
    async fn memory_object_store_shares_data_between_clones() {
        let cfg = Config::load_str("[storage]\nbackend = \"memory\"").unwrap();
        let store = build_object_store(&cfg.storage).unwrap();
        let writer = Arc::clone(&store);
        let reader = Arc::clone(&store);
        assert!(Arc::ptr_eq(&writer, &reader));

        let path = Path::from("test/object");
        let payload = bytes::Bytes::from_static(b"test data");
        writer.put(&path, payload.clone().into()).await.unwrap();
        let actual = reader.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(actual, payload);
    }

    fn s3_section(endpoint: &str, allow_http: bool) -> StorageS3Config {
        StorageS3Config {
            endpoint: endpoint.to_owned(),
            bucket: "ferrolap-test".to_owned(),
            prefix: "p".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http,
        }
    }

    #[test]
    fn s3_requires_its_section_and_validates_the_endpoint() {
        let cfg = Config::load_str("[storage]\nbackend = \"s3\"").unwrap();
        let err = build_object_store(&cfg.storage).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
        assert!(err.message().contains("[storage.s3]"), "{err}");

        let creds = || Credentials::new("AKIDTEST", "test-secret-key-not-real");
        let err = build_s3_binding(&s3_section("https://127.0.0.1:9000", true), creds())
            .err()
            .unwrap();
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
        let err = build_s3_binding(&s3_section("http://10.0.0.5:9000", false), creds())
            .err()
            .unwrap();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
        // 构造不发请求；S3 不产生暂存文件。
        let binding = build_s3_binding(&s3_section("http://127.0.0.1:9", false), creds()).unwrap();
        assert!(binding.staging.is_none());
        let text = format!("{:?}", binding.store);
        assert!(!text.contains("test-secret-key-not-real"), "{text}");
    }

    #[test]
    fn s3_section_rejects_unknown_keys_and_defaults_region() {
        let cfg = Config::load_str(
            "[storage]\nbackend = \"s3\"\n[storage.s3]\nendpoint = \"http://127.0.0.1:9000\"\nbucket = \"b-1\"",
        )
        .unwrap();
        let s3 = cfg.storage.s3.as_ref().unwrap();
        assert_eq!(s3.region, "us-east-1");
        assert_eq!(s3.prefix, "");
        assert!(!s3.allow_http);
        assert!(
            Config::load_str(
                "[storage.s3]\nendpoint = \"http://127.0.0.1:9000\"\nbucket = \"b-1\"\naccess_key = \"x\"",
            )
            .is_err()
        );
    }

    /// 忽略 `PutMode::Create` 的存储：模拟不支持条件写的端点。
    #[derive(Debug)]
    struct IgnoresCreate(InMemory);

    impl std::fmt::Display for IgnoresCreate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("IgnoresCreate")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for IgnoresCreate {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            _opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.0
                .put_opts(location, payload, PutOptions::default())
                .await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.0.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.0.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.0.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.0.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn conditional_create_probe() {
        use futures::TryStreamExt;

        let store = InMemory::new();
        probe_conditional_create(&store).await.unwrap();
        let left: Vec<_> = store.list(None).try_collect().await.unwrap();
        assert!(left.is_empty(), "probe object must be deleted: {left:?}");

        let ignoring = IgnoresCreate(InMemory::new());
        let err = probe_conditional_create(&ignoring).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
        assert!(err.message().contains("_ferrolap/probe/"), "{err}");
        let left: Vec<_> = ignoring.list(None).try_collect().await.unwrap();
        assert!(left.is_empty(), "probe object must be deleted: {left:?}");

        // memory / local 不探测。
        let cfg = StorageConfig::default();
        probe_backend(&cfg, &ignoring).await.unwrap();
    }

    #[tokio::test]
    async fn local_backend_uses_data_dir_storage() {
        let scratch = scratch_dir("factory-local");
        let cfg = StorageConfig {
            backend: StorageBackend::Local,
            data_dir: scratch.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        let store = build_object_store(&cfg).unwrap();
        let root = scratch.path().join("storage");
        assert!(root.is_dir());

        let path = Path::from("prefix/obj");
        let payload = bytes::Bytes::from_static(b"from-factory");
        store.put(&path, payload.clone().into()).await.unwrap();
        let reopened = crate::DurableLocalFileSystem::open(&root).unwrap();
        let got = reopened.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(got, payload);
    }

    #[test]
    fn object_store_assembly_checks_pairing_before_backend_availability() {
        use ErrorKind::InvalidArgument;
        use MetaStoreKind::{Durable, Memory};

        let scratch = scratch_dir("pairing");
        let data_dir = scratch.path().to_string_lossy().into_owned();

        for (meta, backend, expected_error) in [
            (Memory, StorageBackend::Memory, None),
            (Memory, StorageBackend::Local, Some(InvalidArgument)),
            (Memory, StorageBackend::S3, Some(InvalidArgument)),
            (Durable, StorageBackend::Memory, None),
            (Durable, StorageBackend::Local, None),
            // 缺 [storage.s3] 段：参数错误。
            (Durable, StorageBackend::S3, Some(InvalidArgument)),
        ] {
            let cfg = StorageConfig {
                backend,
                data_dir: data_dir.clone(),
                ..Default::default()
            };
            let result = build_object_store_for(meta, &cfg);
            if let Some(kind) = expected_error {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), &kind, "{meta:?} + {backend:?}");
                if meta == Durable {
                    assert!(err.message().contains("[storage.s3]"), "{err}");
                }
            } else {
                assert!(result.is_ok(), "{meta:?} + {backend:?}: {result:?}");
            }
        }
    }

    #[test]
    fn mem_meta_store_requires_memory_object_store() {
        for (backend, allowed) in [
            (StorageBackend::Memory, true),
            (StorageBackend::Local, false),
            (StorageBackend::S3, false),
        ] {
            let result = check_meta_object_store_pairing(MetaStoreKind::Memory, backend);
            if allowed {
                result.unwrap();
            } else {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{backend:?}");
                assert!(
                    err.message()
                        .contains("MemMetaStore can only be paired with the memory object store")
                );
            }
        }
    }
}
