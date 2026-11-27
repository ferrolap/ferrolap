//! 对象存储关闭栅栏（M4 Q7 定案第 1 条）。
//!
//! [`ObjectStoreClose::close`] 等待在途操作（含已取消请求留下的写入），完成
//! flush / fsync 语义，然后拒绝后续操作。必须幂等。本地持久后端由
//! [`crate::DurableLocalFileSystem::close`] 实现；内存与测试注入的存储用
//! [`FencedObjectStore`] 包一层同样的栅栏。

use std::fmt;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;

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
/// 读写与分片上传都在独立线程上跑到结束：调用方取消请求后，底层操作和
/// 栅栏占用仍会保留到完成，`close` 会等到这些在途操作结束。独立运行时
/// 析构后再释放占用，以便等完仍在该运行时上的阻塞工作。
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

impl FencedObjectStore {
    /// 在独立线程上执行存储操作，调用方取消也不会丢掉栅栏占用。
    async fn run_write<T, F>(&self, fut: F) -> ObjResult<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = ObjResult<T>> + Send + 'static,
    {
        drive_to_completion(Arc::clone(&self.fence), fut).await
    }
}

async fn drive_to_completion<T, F>(fence: Arc<CloseFence>, fut: F) -> ObjResult<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = ObjResult<T>> + Send + 'static,
{
    let guard = fence.enter()?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let spawned = thread::Builder::new()
        .name("ferrolap-object-op".to_owned())
        .spawn(move || {
            // 先声明 guard，再声明 runtime：析构时先等运行时退出，再释放占用。
            let _guard = guard;
            let result = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => {
                    let result = runtime.block_on(fut);
                    drop(runtime);
                    result
                }
                Err(err) => Err(object_store::Error::Generic {
                    store: "FencedObjectStore",
                    source: Box::new(err),
                }),
            };
            let _ = tx.send(result);
        });
    if let Err(err) = spawned {
        return Err(object_store::Error::Generic {
            store: "FencedObjectStore",
            source: Box::new(err),
        });
    }
    rx.await.unwrap_or_else(|_| {
        Err(object_store::Error::Generic {
            store: "FencedObjectStore",
            source: Box::new(ClosedError),
        })
    })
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
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        self.run_write(async move { inner.put_opts(&location, payload, opts).await })
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        let upload = self
            .run_write(async move { inner.put_multipart_opts(&location, opts).await })
            .await?;
        let guard = self.fence.enter()?;
        Ok(Box::new(FencedUpload {
            inner: upload,
            fence: Arc::clone(&self.fence),
            _guard: guard,
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        self.run_write(async move { inner.get_opts(&location, options).await })
            .await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[std::ops::Range<u64>],
    ) -> ObjResult<Vec<bytes::Bytes>> {
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        let ranges = ranges.to_vec();
        self.run_write(async move { inner.get_ranges(&location, &ranges).await })
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        let this = self.clone();
        let inner = Arc::clone(&this.inner);
        let collected = async move {
            this.run_write(
                async move { inner.delete_stream(locations).try_collect::<Vec<_>>().await },
            )
            .await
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
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        self.run_write(async move { inner.list_with_delimiter(prefix.as_ref()).await })
            .await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        let inner = Arc::clone(&self.inner);
        let from = from.clone();
        let to = to.clone();
        self.run_write(async move { inner.copy_opts(&from, &to, options).await })
            .await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        let inner = Arc::clone(&self.inner);
        let from = from.clone();
        let to = to.clone();
        self.run_write(async move { inner.rename_opts(&from, &to, options).await })
            .await
    }
}

fn collect_stream(
    store: &FencedObjectStore,
    inner: BoxStream<'static, ObjResult<ObjectMeta>>,
) -> BoxStream<'static, ObjResult<ObjectMeta>> {
    let fence = Arc::clone(&store.fence);
    let collected = async move {
        drive_to_completion(fence, async move { inner.try_collect::<Vec<_>>().await }).await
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
    fence: Arc<CloseFence>,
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
        let part = self.inner.put_part(data);
        let fence = Arc::clone(&self.fence);
        Box::pin(async move { drive_to_completion(fence, part).await })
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
    use std::sync::mpsc;
    use std::time::Duration;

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

    /// 底层 put 在调用方取消后仍继续；`close` 必须等到它结束才返回。
    #[derive(Debug)]
    struct LingeringPut {
        inner: Arc<InMemory>,
        reached: mpsc::Sender<()>,
        release: Mutex<Option<mpsc::Receiver<()>>>,
    }

    impl fmt::Display for LingeringPut {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("LingeringPut")
        }
    }

    #[async_trait]
    impl ObjectStore for LingeringPut {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjResult<PutResult> {
            let _ = self.reached.send(());
            let release = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .expect("lingering put armed once");
            let _ = tokio::task::spawn_blocking(move || release.recv()).await;
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &StorePath,
            opts: PutMultipartOptions,
        ) -> ObjResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &StorePath,
            options: GetOptions,
        ) -> ObjResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjResult<StorePath>>,
        ) -> BoxStream<'static, ObjResult<StorePath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            options: CopyOptions,
        ) -> ObjResult<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            options: RenameOptions,
        ) -> ObjResult<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_waits_for_a_put_that_outlives_its_caller() {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let inner = Arc::new(InMemory::new());
        let binding = bind_object_store(Arc::new(LingeringPut {
            inner: Arc::clone(&inner),
            reached: reached_tx,
            release: Mutex::new(Some(release_rx)),
        }));
        let store = Arc::clone(&binding.store);
        let put = tokio::spawn(async move { store.put(&Path::from("a"), "one".into()).await });
        reached_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("put started");
        put.abort();
        assert!(put.await.unwrap_err().is_cancelled());

        let closer = Arc::clone(&binding.close);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            entered_tx.send(()).unwrap();
            closer.close();
            let _ = done_tx.send(());
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            matches!(
                done_rx.recv_timeout(Duration::from_millis(300)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "close returned before the cancelled put finished"
        );
        release_tx.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("close finished after the lingering put completed");
        let err = binding
            .store
            .put(&Path::from("b"), "two".into())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
        // 经已关闭的栅栏无法再读，改从底层存储确认取消后写入仍完成。
        inner
            .get(&Path::from("a"))
            .await
            .expect("cancelled caller must not drop the in-flight write");
    }
}
