//! Object-store helpers for create, write, and snapshot load.

use bytes::Bytes;
use object_store::{Error as ObjError, ObjectStore, ObjectStoreExt, PutMode, path::Path};

use ferrolap_common::{Error, Result, TableId, Version};
use ferrolap_storage_api::{Manifest, ManifestRef, Snapshot, decode_manifest, decode_snapshot};

/// 以 create-only（`PutMode::Create`）写入一个新对象。
///
/// 按 M4 Q6b 定案第 1 条：段、Manifest、Snapshot 对象不可变，路径带唯一 id
/// 且不复用，路径已存在一律返回 `Internal`（无论字节是否相同），原对象保持
/// 不变。定案中「S3 条件 PUT 超时或 412 时回读整份字节比较」的例外只属于
/// S3 后端，在 S3 后端落地时再加；当前 memory 与 local 后端都不走例外。
pub(crate) async fn put_create(store: &dyn ObjectStore, path: &str, bytes: Vec<u8>) -> Result<()> {
    let location = parse_path(path)?;
    match store
        .put_opts(&location, bytes.into(), PutMode::Create.into())
        .await
    {
        Ok(_) => Ok(()),
        Err(ObjError::AlreadyExists { .. }) => Err(Error::internal(format!(
            "object already exists at {path}; published objects are immutable"
        ))),
        Err(err) => Err(Error::internal(format!("create object {path}: {err}"))),
    }
}

/// Why a published Snapshot / Manifest could not be loaded (storage design §5.6).
///
/// Classified at the point of failure so that callers do not match on error
/// text. The public `Error` stays `Internal` with the same message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoveryFault {
    /// The object does not exist.
    Missing,
    /// The object exists but does not decode.
    Corrupt,
    /// The object decodes but names another table, version, or kind.
    IdentityMismatch,
}

/// Snapshot / Manifest load failure: recovery faults versus other errors
/// (transient object-store errors, invalid paths).
#[derive(Debug)]
pub(crate) enum LoadError {
    /// The object is missing, corrupt, or mismatched.
    Recovery {
        /// Category of the fault. Production paths only need the variant;
        /// tests assert the category. A public, structured error category
        /// needs a `ferrolap_common::Error` change and is a follow-up.
        #[cfg_attr(not(test), allow(dead_code))]
        fault: RecoveryFault,
        /// User-facing error (`Internal`, "table is unavailable ...; not rolled back").
        error: Error,
    },
    /// Any other failure; does not mark the table unavailable.
    Other(Error),
}

impl LoadError {
    fn recovery(fault: RecoveryFault, message: String) -> Self {
        Self::Recovery {
            fault,
            error: Error::internal(message),
        }
    }

    /// Recovery category, if this is a recovery fault.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn fault(&self) -> Option<RecoveryFault> {
        match self {
            Self::Recovery { fault, .. } => Some(*fault),
            Self::Other(_) => None,
        }
    }

    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::Recovery { error, .. } | Self::Other(error) => error,
        }
    }
}

impl From<Error> for LoadError {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

pub(crate) async fn get_object(store: &dyn ObjectStore, path: &str) -> Result<Bytes> {
    get_object_classified(store, path)
        .await
        .map_err(LoadError::into_error)
}

async fn get_object_classified(
    store: &dyn ObjectStore,
    path: &str,
) -> std::result::Result<Bytes, LoadError> {
    let location = parse_path(path)?;
    let object = store.get(&location).await.map_err(|err| {
        if matches!(err, ObjError::NotFound { .. }) {
            LoadError::recovery(
                RecoveryFault::Missing,
                format!("table is unavailable: object missing at {path}; not rolled back"),
            )
        } else {
            LoadError::Other(Error::internal(format!("get object {path}: {err}")))
        }
    })?;
    object
        .bytes()
        .await
        .map_err(|err| LoadError::Other(Error::internal(format!("read object {path}: {err}"))))
}

pub(crate) async fn read_snapshot(
    store: &dyn ObjectStore,
    table: TableId,
    version: Version,
    path: &str,
) -> std::result::Result<Snapshot, LoadError> {
    let bytes = get_object_classified(store, path).await?;
    let snapshot = decode_snapshot(path, &bytes).map_err(|err| {
        LoadError::recovery(
            RecoveryFault::Corrupt,
            format!("table is unavailable: Snapshot corrupt at {path}: {err}; not rolled back"),
        )
    })?;
    if snapshot.table_id != table || snapshot.version != version {
        return Err(LoadError::recovery(
            RecoveryFault::IdentityMismatch,
            format!("table is unavailable: Snapshot identity mismatch at {path}; not rolled back"),
        ));
    }
    Ok(snapshot)
}

pub(crate) async fn read_manifest(
    store: &dyn ObjectStore,
    table: TableId,
    reference: &ManifestRef,
) -> std::result::Result<Manifest, LoadError> {
    let path = &reference.path;
    let bytes = get_object_classified(store, path).await?;
    let manifest = decode_manifest(path, &bytes).map_err(|err| {
        LoadError::recovery(
            RecoveryFault::Corrupt,
            format!("table is unavailable: Manifest corrupt at {path}: {err}; not rolled back"),
        )
    })?;
    if manifest.table_id != table || manifest.kind != reference.kind {
        return Err(LoadError::recovery(
            RecoveryFault::IdentityMismatch,
            format!("table is unavailable: Manifest identity mismatch at {path}; not rolled back"),
        ));
    }
    Ok(manifest)
}

pub(crate) fn parse_path(path: &str) -> Result<Path> {
    Path::parse(path).map_err(|err| Error::internal(format!("invalid object path {path}: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    /// 已存在的路径再写一律失败（同字节、不同字节都是 `Internal`），原对象不变。
    #[tokio::test]
    async fn put_create_rejects_existing_path_even_with_same_bytes() {
        let dir = std::env::temp_dir().join(format!(
            "ferrolap-put-create-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let local = ferrolap_storage_api::DurableLocalFileSystem::open(&dir).unwrap();
        let stores: Vec<(&str, Box<dyn ObjectStore>)> = vec![
            ("memory", Box::new(InMemory::new())),
            ("local", Box::new(local)),
        ];
        for (name, store) in stores {
            let path = "db_1/tbl_1/data/x.parquet";
            put_create(store.as_ref(), path, b"old".to_vec())
                .await
                .unwrap();
            for bytes in [b"old".to_vec(), b"new".to_vec()] {
                let err = put_create(store.as_ref(), path, bytes).await.unwrap_err();
                assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal, "{name}");
                assert!(err.message().contains("already exists"), "{name}");
            }
            let bytes = get_object(store.as_ref(), path).await.unwrap();
            assert_eq!(bytes.as_ref(), b"old", "{name}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn load_errors_are_classified_without_message_matching() {
        let store = InMemory::new();
        // A path that contains the word "corrupt" must still classify as Missing,
        // and a non-recovery error must not look like a recovery fault.
        let err = read_snapshot(
            &store,
            TableId(1),
            Version(0),
            "db_1/tbl_1/snapshot/corrupt.json",
        )
        .await
        .unwrap_err();
        assert_eq!(err.fault(), Some(RecoveryFault::Missing));
        put_create(&store, "db_1/tbl_1/snapshot/x.json", b"not json".to_vec())
            .await
            .unwrap();
        let err = read_snapshot(&store, TableId(1), Version(0), "db_1/tbl_1/snapshot/x.json")
            .await
            .unwrap_err();
        assert_eq!(err.fault(), Some(RecoveryFault::Corrupt));
        let err = read_snapshot(&store, TableId(1), Version(0), "bad//path")
            .await
            .unwrap_err();
        assert_eq!(err.fault(), None);
        assert!(!err.into_error().message().contains("unavailable"));

        let table = ferrolap_catalog::TableMeta::duplicate_column(
            TableId(4),
            ferrolap_common::DbId(1),
            "t",
            Vec::new(),
        );
        let head = crate::handle::write_initial_snapshot(&table, &store)
            .await
            .unwrap();
        let err = read_snapshot(&store, TableId(4), Version(9), &head.snapshot_path)
            .await
            .unwrap_err();
        assert_eq!(err.fault(), Some(RecoveryFault::IdentityMismatch));
        assert!(
            read_snapshot(&store, TableId(4), Version(0), &head.snapshot_path)
                .await
                .is_ok()
        );
    }
}
