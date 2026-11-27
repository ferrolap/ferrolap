//! 对象存储关闭栅栏（M4 Q7 定案第 1 条）。
//!
//! [`ObjectStoreClose::close`] 等待在途操作（含已取消请求留下的写入），完成
//! flush / fsync 语义，然后拒绝后续操作。必须幂等。本地持久后端由
//! [`crate::DurableLocalFileSystem::close`] 实现；内存与测试注入的存储用
//! [`FencedObjectStore`] 包一层同样的栅栏。

use std::fmt;
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as ObjResult,
    UploadPart,
};

/// 对象存储的关闭栅栏。调用方在释放数据目录 `LOCK` 之前必须先调用。
pub trait ObjectStoreClose: Send + Sync {
    /// 等待在途操作结束后拒绝后续操作。可重复调用。
    fn close(&self);
}

impl<T: ObjectStoreClose + ?Sized> ObjectStoreClose for Arc<T> {
    fn close(&self) {
        (**self).close();
    }
}

/// 空操作关闭栅栏（没有在途 I/O 需要等待时使用）。
#[derive(Debug, Default)]
pub struct NoopStoreClose;

impl ObjectStoreClose for NoopStoreClose {
    fn close(&self) {}
}

/// 给任意 [`ObjectStore`] 加上与本地后端同类的关闭栅栏。
///
/// 栅栏占用记在本次操作的 future（或 multipart 上传）上：`close` 会等待这些
/// future 结束，包括测试里同步堵住的 `put`。
#[derive(Clone)]
pub struct FencedObjectStore {
    inner: Arc<dyn ObjectStore>,
    fence: Arc<CloseFence>,
}

impl FencedObjectStore {
    /// 包装一个对象存储。
    pub fn wrap(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fence: Arc::new(CloseFence::new()),
        })
    }
}

impl ObjectStoreClose for FencedObjectStore {
    fn close(&self) {
        self.fence.close();
    }
}

impl fmt::Display for FencedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FencedObjectStore({})", self.inner)
    }
}

impl fmt::Debug for FencedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FencedObjectStore")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStore for FencedObjectStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjResult<PutResult> {
        let _guard = self.fence.enter()?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        let guard = self.fence.enter()?;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(FencedUpload {
            inner,
            _guard: guard,
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        let _guard = self.fence.enter()?;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[std::ops::Range<u64>],
    ) -> ObjResult<Vec<bytes::Bytes>> {
        let _guard = self.fence.enter()?;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        let inner = Arc::clone(&self.inner);
        let fence = Arc::clone(&self.fence);
        let collected = async move {
            let _guard = fence.enter()?;
            inner.delete_stream(locations).try_collect::<Vec<_>>().await
        };
        futures::stream::once(collected)
            .map(|result| match result {
                Ok(items) => futures::stream::iter(items.into_iter().map(Ok)).left_stream(),
                Err(err) => futures::stream::once(async move { Err(err) }).right_stream(),
            })
            .flatten()
            .boxed()
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        collect_stream(self, self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        collect_stream(self, self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
        let _guard = self.fence.enter()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        let _guard = self.fence.enter()?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        let _guard = self.fence.enter()?;
        self.inner.rename_opts(from, to, options).await
    }
}

fn collect_stream(
    store: &FencedObjectStore,
    inner: BoxStream<'static, ObjResult<ObjectMeta>>,
) -> BoxStream<'static, ObjResult<ObjectMeta>> {
    let fence = Arc::clone(&store.fence);
    let collected = async move {
        let _guard = fence.enter()?;
        inner.try_collect::<Vec<_>>().await
    };
    futures::stream::once(collected)
        .map(|result| match result {
            Ok(items) => futures::stream::iter(items.into_iter().map(Ok)).left_stream(),
            Err(err) => futures::stream::once(async move { Err(err) }).right_stream(),
        })
        .flatten()
        .boxed()
}

struct FencedUpload {
    inner: Box<dyn MultipartUpload>,
    _guard: FenceGuard,
}

impl std::fmt::Debug for FencedUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FencedUpload").finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for FencedUpload {
    fn put_part(&mut self, data: object_store::PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> ObjResult<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> ObjResult<()> {
        self.inner.abort().await
    }
}

struct CloseFence {
    state: Mutex<FenceState>,
    cv: Condvar,
}

struct FenceState {
    closed: bool,
    in_flight: usize,
}

struct FenceGuard {
    fence: Arc<CloseFence>,
}

impl CloseFence {
    fn new() -> Self {
        Self {
            state: Mutex::new(FenceState {
                closed: false,
                in_flight: 0,
            }),
            cv: Condvar::new(),
        }
    }

    fn enter(self: &Arc<Self>) -> ObjResult<FenceGuard> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Err(object_store::Error::Generic {
                store: "FencedObjectStore",
                source: Box::new(ClosedError),
            });
        }
        state.in_flight += 1;
        Ok(FenceGuard {
            fence: Arc::clone(self),
        })
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        while state.in_flight > 0 {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

impl Drop for FenceGuard {
    fn drop(&mut self) {
        let mut state = self
            .fence
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.in_flight -= 1;
        if state.in_flight == 0 {
            self.fence.cv.notify_all();
        }
    }
}

#[derive(Debug)]
struct ClosedError;

impl fmt::Display for ClosedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("object store is closed")
    }
}

impl std::error::Error for ClosedError {}

/// 构造时一并返回对象存储与其关闭栅栏。
pub struct ObjectStoreBinding {
    /// 读写共用的对象存储实例。
    pub store: Arc<dyn ObjectStore>,
    /// 与 `store` 对应的关闭栅栏，幂等。
    pub close: Arc<dyn ObjectStoreClose>,
}

/// 给调用方注入的对象存储加上关闭栅栏，供测试与 [`ObjectStoreBinding`] 使用。
pub fn bind_object_store(store: Arc<dyn ObjectStore>) -> ObjectStoreBinding {
    let fenced = FencedObjectStore::wrap(store);
    ObjectStoreBinding {
        store: Arc::clone(&fenced) as Arc<dyn ObjectStore>,
        close: fenced,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, path::Path};

    #[tokio::test]
    async fn close_is_idempotent_and_rejects_later_puts() {
        let binding = bind_object_store(Arc::new(InMemory::new()));
        binding
            .store
            .put(&Path::from("a"), "one".into())
            .await
            .unwrap();
        binding.close.close();
        binding.close.close();
        let err = binding
            .store
            .put(&Path::from("b"), "two".into())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }
}
