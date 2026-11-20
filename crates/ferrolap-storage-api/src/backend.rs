use std::sync::Arc;

use ferrolap_common::{Error, Result, StorageBackend, StorageConfig};
use object_store::{ObjectStore, memory::InMemory};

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
/// M1 implements only `memory`. Its objects exist only in process memory and
/// are lost when the process exits.
/// The `local` and `s3` backends return `Unsupported` pending storage S1.
/// The memory backend works independently of the `object_store` features
/// `fs` and `aws`.
pub fn build_object_store(cfg: &StorageConfig) -> Result<Arc<dyn ObjectStore>> {
    let backend = match cfg.backend {
        StorageBackend::Memory => return Ok(Arc::new(InMemory::new())),
        StorageBackend::Local => "local",
        StorageBackend::S3 => "s3",
    };
    Err(Error::unsupported(format!(
        "storage.backend = {backend} is not available in M1 (storage S1 / 存储 S1)"
    )))
}

/// Checks metadata and object-store pairing, then builds the configured object store.
///
/// Pairing errors take precedence over backend availability errors.
pub fn build_object_store_for(
    meta: MetaStoreKind,
    cfg: &StorageConfig,
) -> Result<Arc<dyn ObjectStore>> {
    check_meta_object_store_pairing(meta, cfg.backend)?;
    build_object_store(cfg)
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
    use ferrolap_common::{Config, ErrorKind};
    use object_store::{ObjectStoreExt, path::Path};

    use super::*;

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
    fn local_and_s3_are_reserved_for_storage_s1() {
        for backend in ["local", "s3"] {
            let cfg = Config::load_str(&format!("[storage]\nbackend = {backend:?}")).unwrap();
            let err = build_object_store(&cfg.storage).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
            assert!(err.message().contains(backend));
            assert!(err.message().contains("存储 S1"));
        }
    }

    #[test]
    fn object_store_assembly_checks_pairing_before_backend_availability() {
        use ErrorKind::{InvalidArgument, Unsupported};
        use MetaStoreKind::{Durable, Memory};

        for (meta, backend, expected_error) in [
            (Memory, StorageBackend::Memory, None),
            (Memory, StorageBackend::Local, Some(InvalidArgument)),
            (Memory, StorageBackend::S3, Some(InvalidArgument)),
            (Durable, StorageBackend::Memory, None),
            (Durable, StorageBackend::Local, Some(Unsupported)),
            (Durable, StorageBackend::S3, Some(Unsupported)),
        ] {
            let cfg = StorageConfig {
                backend,
                ..Default::default()
            };
            let result = build_object_store_for(meta, &cfg);
            if let Some(kind) = expected_error {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), &kind, "{meta:?} + {backend:?}");
                if kind == Unsupported {
                    assert!(err.message().contains("存储 S1"));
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
