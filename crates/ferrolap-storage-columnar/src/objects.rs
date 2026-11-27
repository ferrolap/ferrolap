//! Object-store helpers for create, write, and snapshot load.

use bytes::Bytes;
use object_store::{Error as ObjError, ObjectStore, ObjectStoreExt, PutMode, path::Path};

use ferrolap_common::{Error, Result, TableId, Version};
use ferrolap_storage_api::{Manifest, ManifestRef, Snapshot, decode_manifest, decode_snapshot};

pub(crate) async fn put_create(store: &dyn ObjectStore, path: &str, bytes: Vec<u8>) -> Result<()> {
    let location = parse_path(path)?;
    match store
        .put_opts(&location, bytes.clone().into(), PutMode::Create.into())
        .await
    {
        Ok(_) => Ok(()),
        Err(ObjError::AlreadyExists { .. }) => {
            let existing = get_object(store, path).await?;
            if existing.as_ref() == bytes.as_slice() {
                Ok(())
            } else {
                Err(Error::internal(format!(
                    "object already exists at {path} with different bytes"
                )))
            }
        }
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
