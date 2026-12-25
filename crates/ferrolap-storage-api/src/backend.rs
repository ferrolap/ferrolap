use std::path::PathBuf;
use std::sync::Arc;

use ferrolap_common::{Error, Result, StorageBackend, StorageConfig, StorageS3Config};
use object_store::{ObjectStore, memory::InMemory};

use crate::s3::{Credentials, S3Settings, S3Store, validate_settings};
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
        StorageBackend::S3 => Ok(bind_object_store(Arc::new(s3_store(cfg)?))),
    }
}

/// 按 `[storage.s3]` 与凭据环境变量构造 [`S3Store`]；先校验参数再读凭据，
/// 使 `https` endpoint 无论凭据是否齐全都返回 Unsupported。
fn s3_store(cfg: &StorageConfig) -> Result<S3Store> {
    let settings = s3_settings(cfg.s3.as_ref().ok_or_else(|| {
        Error::invalid_argument("storage.backend = \"s3\" requires a [storage.s3] section")
    })?);
    validate_settings(&settings)?;
    let credentials = Credentials::from_env().ok_or_else(|| {
        Error::invalid_argument(
            "storage.backend = \"s3\" requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the environment",
        )
    })?;
    S3Store::new(&settings, credentials)
}

fn s3_settings(section: &StorageS3Config) -> S3Settings {
    S3Settings {
        endpoint: section.endpoint.clone(),
        bucket: section.bucket.clone(),
        prefix: section.prefix.clone(),
        region: section.region.clone(),
        allow_http: section.allow_http,
    }
}

/// 启动探测：确认后端满足条件写语义（存储设计 §4.4）。`memory` / `local`
/// 无需探测；`s3` 按同一配置构造客户端，见 [`S3Store::probe_conditional_create`]。
/// 不符时返回 Unsupported，调用方据此拒绝启动。
pub async fn probe_backend(cfg: &StorageConfig) -> Result<()> {
    match cfg.backend {
        StorageBackend::Memory | StorageBackend::Local => Ok(()),
        StorageBackend::S3 => s3_store(cfg)?.probe_conditional_create().await,
    }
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

        // 参数先于凭据校验。M9-8A §2.2：https 端点放行（不受 allow_http 限制）；
        // 非回环 http 在 allow_http = false 时仍是参数错误；其他 scheme 仍拒绝。
        validate_settings(&s3_settings(&s3_section("https://127.0.0.1:9000", true))).unwrap();
        validate_settings(&s3_settings(&s3_section("https://10.0.0.5:9000", false))).unwrap();
        let err =
            validate_settings(&s3_settings(&s3_section("ftp://127.0.0.1:9000", true))).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
        let err = validate_settings(&s3_settings(&s3_section("http://10.0.0.5:9000", false)))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
        // 构造不发请求；S3 不产生暂存文件；凭据不出现在 Debug 输出里。
        let store = S3Store::new(
            &s3_settings(&s3_section("http://127.0.0.1:9", false)),
            Credentials::new("AKIDTEST", "test-secret-key-not-real"),
        )
        .unwrap();
        let binding = bind_object_store(Arc::new(store));
        assert!(binding.staging.is_none());
        let text = format!("{:?}", binding.store);
        assert!(!text.contains("test-secret-key-not-real"), "{text}");
        assert!(!text.contains("AKIDTEST"), "{text}");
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

    #[tokio::test]
    async fn memory_and_local_backends_are_not_probed() {
        probe_backend(&StorageConfig::default()).await.unwrap();
        let cfg = StorageConfig {
            backend: StorageBackend::Local,
            ..Default::default()
        };
        probe_backend(&cfg).await.unwrap();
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
