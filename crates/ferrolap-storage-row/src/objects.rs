//! 对象存储读写辅助（`PutMode::Create`）。

use bytes::Bytes;
use ferrolap_common::{Error, Result};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};

/// 条件创建对象；已存在返回 `Internal`（与 MemEngine 一致）。
pub async fn put_create(store: &dyn ObjectStore, path: &str, bytes: Vec<u8>) -> Result<()> {
    store
        .put_opts(&Path::from(path), bytes.into(), PutMode::Create.into())
        .await
        .map_err(|err| Error::internal(format!("创建对象 {path}: {err}")))?;
    Ok(())
}

/// 读取完整对象。
pub async fn get_object(store: &dyn ObjectStore, path: &str) -> Result<Bytes> {
    let result = store
        .get(&Path::from(path))
        .await
        .map_err(|err| Error::internal(format!("读取对象 {path}: {err}")))?;
    result
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("读取对象体 {path}: {err}")))
}
