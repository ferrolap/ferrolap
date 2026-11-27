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

pub(crate) async fn get_object(store: &dyn ObjectStore, path: &str) -> Result<Bytes> {
    let location = parse_path(path)?;
    let object = store
        .get(&location)
        .await
        .map_err(|err| object_get_error(path, err))?;
    object
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("read object {path}: {err}")))
}

pub(crate) async fn read_snapshot(
    store: &dyn ObjectStore,
    table: TableId,
    version: Version,
    path: &str,
) -> Result<Snapshot> {
    let snapshot = decode_snapshot(path, &get_object(store, path).await?).map_err(|err| {
        Error::internal(format!(
            "table is unavailable: Snapshot corrupt at {path}: {err}; not rolled back"
        ))
    })?;
    if snapshot.table_id != table || snapshot.version != version {
        return Err(Error::internal(format!(
            "table is unavailable: Snapshot identity mismatch at {path}; not rolled back"
        )));
    }
    Ok(snapshot)
}

pub(crate) async fn read_manifest(
    store: &dyn ObjectStore,
    table: TableId,
    reference: &ManifestRef,
) -> Result<Manifest> {
    let path = &reference.path;
    let manifest = decode_manifest(path, &get_object(store, path).await?).map_err(|err| {
        Error::internal(format!(
            "table is unavailable: Manifest corrupt at {path}: {err}; not rolled back"
        ))
    })?;
    if manifest.table_id != table || manifest.kind != reference.kind {
        return Err(Error::internal(format!(
            "table is unavailable: Manifest identity mismatch at {path}; not rolled back"
        )));
    }
    Ok(manifest)
}

fn parse_path(path: &str) -> Result<Path> {
    Path::parse(path).map_err(|err| Error::internal(format!("invalid object path {path}: {err}")))
}

fn object_get_error(path: &str, err: ObjError) -> Error {
    if matches!(err, ObjError::NotFound { .. }) {
        Error::internal(format!(
            "table is unavailable: object missing at {path}; not rolled back"
        ))
    } else {
        Error::internal(format!("get object {path}: {err}"))
    }
}
