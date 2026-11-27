use std::path::PathBuf;
use std::sync::Arc;

use ferrolap_common::{Error, Result, StorageBackend, StorageConfig};
use object_store::{ObjectStore, memory::InMemory};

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
/// `s3` returns `Unsupported` with the message `s3 backend unsupported in
/// current phase` (M4 Q7 ruling 3, DEP-06); `ferrolapd` exits non-zero.
pub fn build_object_store(cfg: &StorageConfig) -> Result<Arc<dyn ObjectStore>> {
    Ok(build_object_store_binding(cfg)?.store)
}

/// 按配置构造对象存储，并返回对应的关闭栅栏。
///
/// `memory` 会包一层 [`crate::FencedObjectStore`]，使 `close()` 等待在途操作。
/// `local` 的关闭栅栏就是 [`DurableLocalFileSystem::close`]。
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
        StorageBackend::S3 => Err(Error::unsupported(
            "s3 backend unsupported in current phase",
        )),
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

    #[test]
    fn s3_is_still_unsupported() {
        let cfg = Config::load_str("[storage]\nbackend = \"s3\"").unwrap();
        let err = build_object_store(&cfg.storage).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert_eq!(err.message(), "s3 backend unsupported in current phase");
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
        use ErrorKind::{InvalidArgument, Unsupported};
        use MetaStoreKind::{Durable, Memory};

        let scratch = scratch_dir("pairing");
        let data_dir = scratch.path().to_string_lossy().into_owned();

        for (meta, backend, expected_error) in [
            (Memory, StorageBackend::Memory, None),
            (Memory, StorageBackend::Local, Some(InvalidArgument)),
            (Memory, StorageBackend::S3, Some(InvalidArgument)),
            (Durable, StorageBackend::Memory, None),
            (Durable, StorageBackend::Local, None),
            (Durable, StorageBackend::S3, Some(Unsupported)),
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
                if kind == Unsupported {
                    assert_eq!(err.message(), "s3 backend unsupported in current phase");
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
