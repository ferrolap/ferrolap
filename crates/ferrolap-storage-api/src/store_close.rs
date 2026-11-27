//! 对象存储关闭栅栏（M4 Q7 定案第 1 条）。
//!
//! [`ObjectStoreClose::close`] 等待在途操作（含已取消请求留下的写入），完成
//! flush / fsync 语义，然后拒绝后续操作。必须幂等。本地持久后端由
//! [`crate::DurableLocalFileSystem::close`] 实现；内存与测试注入的存储用
//! [`FencedObjectStore`] 包一层同样的栅栏。

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::thread;

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, Error as ObjError, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result as ObjResult, UploadPart,
};

/// 对象存储的关闭栅栏。调用方在释放数据目录 `LOCK` 之前必须先调用。
pub trait ObjectStoreClose: Send + Sync {
    /// 等待在途操作结束后拒绝后续操作。可重复调用。
    fn close(&self);

    /// 非阻塞：拒绝后续新操作，不等待在途操作。
    ///
    /// `Server` 的 Drop 兜底用它封住新写入，显式 [`Self::close`] 再等待在途
    /// 操作并完成 flush / fsync。默认转调 [`Self::close`] 的实现必须覆盖本
    /// 方法，以免兜底路径做阻塞 I/O。
    fn reject_new(&self);
}

impl<T: ObjectStoreClose + ?Sized> ObjectStoreClose for Arc<T> {
    fn close(&self) {
        (**self).close();
    }

    fn reject_new(&self) {
        (**self).reject_new();
    }
}

/// 空操作关闭栅栏（没有在途 I/O 需要等待时使用）。
#[derive(Debug, Default)]
pub struct NoopStoreClose;

impl ObjectStoreClose for NoopStoreClose {
    fn close(&self) {}

    fn reject_new(&self) {}
}

/// 给任意 [`ObjectStore`] 加上与本地后端同类的关闭栅栏。
///
/// 读写与已开始的分片操作都在独立线程上跑到结束：调用方取消请求后，底层
/// 操作和栅栏占用仍会保留到完成，`close` 会等到这些在途操作结束。列表和
/// 读取响应体由持有占用的工作端增量交付，关闭可以打断交付。闲置的分片
/// 上传不占用栅栏；终止责任在句柄所有者于结束时 abort 或 Drop，`close()`
/// 不等待闲置句柄。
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
            fence: Arc::new(CloseFence::new("FencedObjectStore")),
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

    fn reject_new(&self) {
        self.fence.reject_new();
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
        let fence = Arc::clone(&self.fence);
        let guard = fence.enter()?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let spawned = thread::Builder::new()
            .name("ferrolap-object-op".to_owned())
            .spawn(move || {
                // 创建与句柄交接共用这一次占用；交接完成或失败后再释放。
                let _guard = guard;
                let result = match current_thread_runtime() {
                    Ok(runtime) => {
                        let result = runtime.block_on(inner.put_multipart_opts(&location, opts));
                        drop(runtime);
                        result
                    }
                    Err(err) => Err(generic_err(err)),
                };
                match result {
                    Ok(upload) => {
                        if tx.send(Ok(upload)).is_err() {
                            // 调用方已取消，底层上传句柄随未取走的发送被丢弃。
                            // 闲置句柄不占用栅栏；终止由所有者 abort 或 Drop。
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err));
                    }
                }
            });
        if let Err(err) = spawned {
            return Err(generic_err(err));
        }
        let upload = rx.await.unwrap_or_else(|_| Err(generic_err(ClosedError)))?;
        Ok(Box::new(FencedUpload {
            inner: Arc::new(Mutex::new(Some(upload))),
            fence,
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        get_opts_with_fenced_body(Arc::clone(&self.fence), async move {
            inner.get_opts(&location, options).await
        })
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
        let inner = Arc::clone(&self.inner);
        let fence = Arc::clone(&self.fence);
        locations
            .then(move |item| {
                let inner = Arc::clone(&inner);
                let fence = Arc::clone(&fence);
                async move {
                    let path = item?;
                    drive_to_completion(fence, async move {
                        inner.delete(&path).await?;
                        Ok(path)
                    })
                    .await
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        pipe_stream(Arc::clone(&self.fence), move || inner.list(prefix.as_ref()))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        let offset = offset.clone();
        pipe_stream(Arc::clone(&self.fence), move || {
            inner.list_with_offset(prefix.as_ref(), &offset)
        })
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

fn generic_err(err: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> object_store::Error {
    store_err("FencedObjectStore", err)
}

fn store_err(
    store: &'static str,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> object_store::Error {
    object_store::Error::Generic {
        store,
        source: err.into(),
    }
}

pub(crate) async fn get_opts_with_fenced_body<F>(
    fence: Arc<CloseFence>,
    work: F,
) -> ObjResult<GetResult>
where
    F: std::future::Future<Output = ObjResult<GetResult>> + Send + 'static,
{
    let guard = fence.enter()?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let work_fence = Arc::clone(&fence);
    let spawned = thread::Builder::new()
        .name("ferrolap-object-get".to_owned())
        .spawn(move || {
            let _guard = guard;
            match current_thread_runtime() {
                Ok(runtime) => {
                    let pumped = runtime.block_on(async move {
                        match work.await {
                            Ok(got) => {
                                let GetResult {
                                    payload,
                                    meta,
                                    range,
                                    attributes,
                                } = got;
                                let (chunk_tx, chunk_rx) =
                                    tokio::sync::mpsc::channel(STREAM_PIPE_CAPACITY);
                                let (term_tx, term_rx) = tokio::sync::oneshot::channel();
                                let body = payload_to_stream(
                                    payload,
                                    meta.clone(),
                                    range.clone(),
                                    attributes.clone(),
                                );
                                let delivered = GetResult {
                                    payload: GetResultPayload::Stream(receiver_stream(
                                        chunk_rx,
                                        term_rx,
                                        work_fence.store,
                                    )),
                                    meta,
                                    range,
                                    attributes,
                                };
                                if tx.send(Ok(delivered)).is_err() {
                                    return None;
                                }
                                let end = pump_stream(body, chunk_tx, &work_fence).await;
                                Some((term_tx, end))
                            }
                            Err(err) => {
                                let _ = tx.send(Err(err));
                                None
                            }
                        }
                    });
                    drop(runtime);
                    if let Some((term_tx, end)) = pumped {
                        let _ = term_tx.send(end);
                    }
                }
                Err(err) => {
                    let _ = tx.send(Err(work_fence.closed_like(err)));
                }
            }
        });
    if let Err(err) = spawned {
        return Err(fence.closed_like(err));
    }
    rx.await.unwrap_or_else(|_| Err(fence.closed_err()))
}

pub(crate) fn current_thread_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

const STREAM_PIPE_CAPACITY: usize = 16;

enum StreamEnd {
    Finished,
    Failed(ObjError),
}

fn receiver_stream<T: Send + 'static>(
    rx: tokio::sync::mpsc::Receiver<ObjResult<T>>,
    term: tokio::sync::oneshot::Receiver<StreamEnd>,
    store: &'static str,
) -> BoxStream<'static, ObjResult<T>> {
    // collect_bytes 会在流结束后再 poll 一次；未 fuse 时会因此 panic。
    StreamPipe {
        rx: Some(rx),
        term: Some(term),
        store,
        done: false,
    }
    .fuse()
    .boxed()
}

/// 先交付通道里已有的条目，再交付一次终止错误（若有）。
/// 终止通道被意外断开时视为工作端异常退出，不能当成正常结束。
struct StreamPipe<T> {
    rx: Option<tokio::sync::mpsc::Receiver<ObjResult<T>>>,
    term: Option<tokio::sync::oneshot::Receiver<StreamEnd>>,
    store: &'static str,
    done: bool,
}

impl<T: Send + 'static> Stream for StreamPipe<T> {
    type Item = ObjResult<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(rx) = this.rx.as_mut() {
            match rx.poll_recv(cx) {
                Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.rx = None;
                }
            }
        }
        if let Some(term) = this.term.as_mut() {
            match Pin::new(term).poll(cx) {
                Poll::Ready(Ok(StreamEnd::Failed(err))) => {
                    this.term = None;
                    this.done = true;
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(Ok(StreamEnd::Finished)) => {
                    this.term = None;
                    this.done = true;
                    return Poll::Ready(None);
                }
                Poll::Ready(Err(_)) => {
                    this.term = None;
                    this.done = true;
                    return Poll::Ready(Some(Err(store_err(
                        this.store,
                        "object stream worker dropped",
                    ))));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        this.done = true;
        Poll::Ready(None)
    }
}

fn payload_to_stream(
    payload: GetResultPayload,
    meta: ObjectMeta,
    range: std::ops::Range<u64>,
    attributes: object_store::Attributes,
) -> BoxStream<'static, ObjResult<Bytes>> {
    GetResult {
        payload,
        meta,
        range,
        attributes,
    }
    .into_stream()
}

async fn pump_stream<T: Send + 'static>(
    mut inner: BoxStream<'static, ObjResult<T>>,
    tx: tokio::sync::mpsc::Sender<ObjResult<T>>,
    fence: &CloseFence,
) -> StreamEnd {
    // 关闭错误走独立通道，避免有界缓冲已满时丢失终止状态。
    // 终止状态在底层流和运行时析构后再发送，避免把析构阶段的
    // panic 覆盖成已经发出的正常结束。
    let interrupted = 'pump: loop {
        tokio::select! {
            biased;
            _ = fence.closed() => break 'pump true,
            _ = tx.closed() => break 'pump false,
            item = inner.next() => {
                match item {
                    Some(item) => {
                        tokio::select! {
                            biased;
                            _ = fence.closed() => break 'pump true,
                            result = tx.send(item) => {
                                if result.is_err() {
                                    break 'pump false;
                                }
                            }
                        }
                    }
                    None => break 'pump false,
                }
            }
        }
    };
    if interrupted {
        StreamEnd::Failed(fence.closed_err())
    } else {
        StreamEnd::Finished
    }
}

pub(crate) fn pipe_stream<T, F>(
    fence: Arc<CloseFence>,
    make_inner: F,
) -> BoxStream<'static, ObjResult<T>>
where
    T: Send + 'static,
    F: FnOnce() -> BoxStream<'static, ObjResult<T>> + Send + 'static,
{
    Box::pin(PipedStream {
        fence: Some(fence),
        make_inner: Some(Box::new(make_inner)),
        pipe: None,
    })
}

/// 首次轮询时才准入并构造底层流，逐项交付，保留错误前已产生的条目。
struct PipedStream<T> {
    fence: Option<Arc<CloseFence>>,
    make_inner: Option<Box<dyn FnOnce() -> BoxStream<'static, ObjResult<T>> + Send>>,
    pipe: Option<StreamPipe<T>>,
}

impl<T: Send + 'static> Stream for PipedStream<T> {
    type Item = ObjResult<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.pipe.is_none() {
            let fence = this.fence.take().expect("piped stream starts once");
            let make_inner = this.make_inner.take().expect("piped stream starts once");
            let (tx, rx) = tokio::sync::mpsc::channel(STREAM_PIPE_CAPACITY);
            let (term_tx, term_rx) = tokio::sync::oneshot::channel();
            this.pipe = Some(StreamPipe {
                rx: Some(rx),
                term: Some(term_rx),
                store: fence.store,
                done: false,
            });
            match fence.enter() {
                Err(err) => {
                    let _ = term_tx.send(StreamEnd::Failed(err));
                }
                Ok(guard) => {
                    let err_tx = tx.clone();
                    let store = fence.store;
                    let spawned = thread::Builder::new()
                        .name("ferrolap-object-stream".to_owned())
                        .spawn(move || {
                            let _guard = guard;
                            match current_thread_runtime() {
                                Ok(runtime) => {
                                    let end = runtime.block_on(async move {
                                        // 在工作线程运行时内构造底层流，允许注入后端
                                        // 在 list 构造阶段使用 Handle::current() 等接口。
                                        let inner = make_inner();
                                        pump_stream(inner, tx, &fence).await
                                    });
                                    drop(runtime);
                                    let _ = term_tx.send(end);
                                }
                                Err(err) => {
                                    let _ = term_tx.send(StreamEnd::Failed(store_err(store, err)));
                                }
                            }
                        });
                    if let Err(err) = spawned {
                        let _ = err_tx.try_send(Err(store_err(store, err)));
                    }
                }
            }
        }
        Pin::new(this.pipe.as_mut().expect("piped stream receiver")).poll_next(cx)
    }
}

struct FencedUpload {
    inner: Arc<Mutex<Option<Box<dyn MultipartUpload>>>>,
    fence: Arc<CloseFence>,
}

impl std::fmt::Debug for FencedUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FencedUpload").finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for FencedUpload {
    fn put_part(&mut self, data: object_store::PutPayload) -> UploadPart {
        let inner = Arc::clone(&self.inner);
        let fence = Arc::clone(&self.fence);
        // 调用当时先准入并按顺序登记底层分片；返回的 future 首次轮询时
        // 再为实际 I/O 准入。两次准入之间若已关闭，分片 I/O 会返回关闭错误。
        let registered = (|| {
            let _admit = fence.enter()?;
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            match guard.as_mut() {
                Some(upload) => Ok(upload.put_part(data)),
                None => Err(generic_err(ClosedError)),
            }
        })();
        match registered {
            Err(err) => Box::pin(async move { Err(err) }),
            Ok(part) => Box::pin(async move { drive_to_completion(fence, part).await }),
        }
    }

    async fn complete(&mut self) -> ObjResult<PutResult> {
        let inner = Arc::clone(&self.inner);
        drive_to_completion(Arc::clone(&self.fence), async move {
            let mut upload = {
                let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
                guard.take().ok_or_else(|| generic_err(ClosedError))?
            };
            let result = upload.complete().await;
            if result.is_err() {
                *inner.lock().unwrap_or_else(PoisonError::into_inner) = Some(upload);
            }
            result
        })
        .await
    }

    async fn abort(&mut self) -> ObjResult<()> {
        let inner = Arc::clone(&self.inner);
        drive_to_completion(Arc::clone(&self.fence), async move {
            let mut upload = {
                let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
                guard.take().ok_or_else(|| generic_err(ClosedError))?
            };
            let result = upload.abort().await;
            if result.is_err() {
                *inner.lock().unwrap_or_else(PoisonError::into_inner) = Some(upload);
            }
            result
        })
        .await
    }
}

pub(crate) struct CloseFence {
    state: Mutex<FenceState>,
    cv: Condvar,
    store: &'static str,
}

struct FenceState {
    closed: bool,
    in_flight: usize,
    close_waiters: Vec<(u64, std::task::Waker)>,
    next_waiter: u64,
}

pub(crate) struct FenceGuard {
    fence: Arc<CloseFence>,
}

impl CloseFence {
    pub(crate) fn new(store: &'static str) -> Self {
        Self {
            state: Mutex::new(FenceState {
                closed: false,
                in_flight: 0,
                close_waiters: Vec::new(),
                next_waiter: 0,
            }),
            cv: Condvar::new(),
            store,
        }
    }

    pub(crate) fn enter(self: &Arc<Self>) -> ObjResult<FenceGuard> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Err(self.closed_err());
        }
        state.in_flight += 1;
        Ok(FenceGuard {
            fence: Arc::clone(self),
        })
    }

    /// 非阻塞：拒绝后续新操作，不等待在途操作。给 `Server` Drop 兜底用。
    pub(crate) fn reject_new(&self) {
        let waiters = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
            std::mem::take(&mut state.close_waiters)
        };
        for (_, waker) in waiters {
            waker.wake();
        }
    }

    pub(crate) fn close(&self) {
        self.reject_new();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.in_flight > 0 {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn closed(&self) -> ClosedWatch<'_> {
        ClosedWatch {
            fence: self,
            id: None,
        }
    }

    pub(crate) fn closed_err(&self) -> object_store::Error {
        store_err(self.store, ClosedError)
    }

    fn closed_like(
        &self,
        err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> object_store::Error {
        store_err(self.store, err)
    }
}

/// 在持有栅栏锁的情况下登记 waker，已关闭则立即就绪，不会错过信号。
/// 流正常结束或 future 被丢弃时注销登记，避免唤醒器随请求累积。
struct ClosedWatch<'a> {
    fence: &'a CloseFence,
    id: Option<u64>,
}

impl Future for ClosedWatch<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = this
            .fence
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            this.id = None;
            return Poll::Ready(());
        }
        let waker = cx.waker();
        if let Some(id) = this.id {
            if let Some((_, existing)) = state
                .close_waiters
                .iter_mut()
                .find(|(existing_id, _)| *existing_id == id)
            {
                if !existing.will_wake(waker) {
                    *existing = waker.clone();
                }
            } else {
                state.close_waiters.push((id, waker.clone()));
            }
        } else {
            let id = state.next_waiter;
            state.next_waiter += 1;
            this.id = Some(id);
            state.close_waiters.push((id, waker.clone()));
        }
        Poll::Pending
    }
}

impl Drop for ClosedWatch<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let mut state = self
                .fence
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.close_waiters.retain(|(existing, _)| *existing != id);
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
    /// 本地后端的持久文件系统，供 §5.7 `#<n>` 残留收集使用；memory 路径为 `None`。
    pub staging: Option<Arc<crate::DurableLocalFileSystem>>,
}

/// 给调用方注入的对象存储加上关闭栅栏，供测试与 [`ObjectStoreBinding`] 使用。
pub fn bind_object_store(store: Arc<dyn ObjectStore>) -> ObjectStoreBinding {
    let fenced = FencedObjectStore::wrap(store);
    ObjectStoreBinding {
        store: Arc::clone(&fenced) as Arc<dyn ObjectStore>,
        close: fenced,
        staging: None,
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_does_not_wait_for_an_idle_multipart_upload() {
        let binding = bind_object_store(Arc::new(InMemory::new()));
        let mut upload = binding
            .store
            .put_multipart(&Path::from("part"))
            .await
            .unwrap();
        let closer = Arc::clone(&binding.close);
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            closer.close();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("close must not wait for an idle multipart upload");
        let err = upload.put_part("x".into()).await.unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }

    #[tokio::test]
    async fn delete_stream_returns_a_result_for_each_admitted_path() {
        let binding = bind_object_store(Arc::new(InMemory::new()));
        binding
            .store
            .put(&Path::from("a"), "one".into())
            .await
            .unwrap();
        binding
            .store
            .put(&Path::from("b"), "two".into())
            .await
            .unwrap();
        let results: Vec<_> = binding
            .store
            .delete_stream(
                futures::stream::iter([
                    Ok(Path::from("a")),
                    Ok(Path::from("missing")),
                    Ok(Path::from("b")),
                ])
                .boxed(),
            )
            .collect()
            .await;
        assert_eq!(results.len(), 3, "{results:?}");
        assert_eq!(results[0].as_ref().unwrap().as_ref(), "a");
        assert_eq!(results[1].as_ref().unwrap().as_ref(), "missing");
        assert_eq!(results[2].as_ref().unwrap().as_ref(), "b");
        binding.close.close();
        let after: Vec<_> = binding
            .store
            .delete_stream(futures::stream::iter([Ok(Path::from("c"))]).boxed())
            .collect()
            .await;
        assert_eq!(after.len(), 1, "{after:?}");
        assert!(
            after[0]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("closed"),
            "{after:?}"
        );
    }

    #[tokio::test]
    async fn get_opts_preserves_range_and_body_metadata() {
        let binding = bind_object_store(Arc::new(InMemory::new()));
        binding
            .store
            .put(&Path::from("a"), "one".into())
            .await
            .unwrap();
        let got = binding.store.get(&Path::from("a")).await.unwrap();
        assert_eq!(got.meta.location.as_ref(), "a");
        assert_eq!(got.range, 0..3);
        let bytes = got.bytes().await.unwrap();
        assert_eq!(bytes.as_ref(), b"one");
    }

    /// 底层响应体在调用方等待期间阻塞时，关闭会打断交付并返回。
    #[derive(Debug)]
    struct LingeringGet {
        inner: Arc<InMemory>,
        reached: mpsc::Sender<()>,
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl fmt::Display for LingeringGet {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("LingeringGet")
        }
    }

    #[async_trait]
    impl ObjectStore for LingeringGet {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjResult<PutResult> {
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
            let got = self.inner.get_opts(location, options).await?;
            let _ = self.reached.send(());
            let release = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .expect("lingering get armed once");
            let stream = futures::stream::once(async move {
                let _ = release.await;
                Ok(Bytes::from_static(b"one"))
            });
            Ok(GetResult {
                payload: GetResultPayload::Stream(stream.boxed()),
                meta: got.meta,
                range: got.range,
                attributes: got.attributes,
            })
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
    async fn close_interrupts_get_opts_body_delivery() {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel();
        let inner = Arc::new(InMemory::new());
        inner.put(&Path::from("a"), "one".into()).await.unwrap();
        let binding = bind_object_store(Arc::new(LingeringGet {
            inner,
            reached: reached_tx,
            release: Mutex::new(Some(release_rx)),
        }));
        let store = Arc::clone(&binding.store);
        let body = tokio::spawn(async move {
            let got = store.get(&Path::from("a")).await.unwrap();
            got.into_stream().next().await
        });
        reached_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("get body started");
        let closer = Arc::clone(&binding.close);
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            closer.close();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("close must interrupt body delivery and return");
        let item = tokio::time::timeout(Duration::from_secs(2), body)
            .await
            .expect("caller is not stuck after close interrupts delivery")
            .expect("body task");
        let err = item
            .expect("closed interrupt yields an error item")
            .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_pending_get_body_releases_the_fence() {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel();
        let inner = Arc::new(InMemory::new());
        inner.put(&Path::from("a"), "one".into()).await.unwrap();
        let binding = bind_object_store(Arc::new(LingeringGet {
            inner,
            reached: reached_tx,
            release: Mutex::new(Some(release_rx)),
        }));
        let store = Arc::clone(&binding.store);
        let got = store.get(&Path::from("a")).await.unwrap();
        reached_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("get body started");
        drop(got);
        let closer = Arc::clone(&binding.close);
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            closer.close();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("close must not wait after the caller dropped a pending body");
    }

    /// 底层 list / get 按需计数，便于测试填满有界缓冲后再关闭。
    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<InMemory>,
        produced: Arc<std::sync::atomic::AtomicUsize>,
        list_starts: Arc<std::sync::atomic::AtomicUsize>,
        chunks: usize,
    }

    impl fmt::Display for CountingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("CountingStore")
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjResult<PutResult> {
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
            let got = self.inner.get_opts(location, options).await?;
            let produced = Arc::clone(&self.produced);
            let chunks = self.chunks;
            let stream = futures::stream::iter((0..chunks).map(move |_| {
                produced.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Bytes::from_static(b"x"))
            }));
            Ok(GetResult {
                payload: GetResultPayload::Stream(stream.boxed()),
                meta: got.meta,
                range: got.range,
                attributes: got.attributes,
            })
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjResult<StorePath>>,
        ) -> BoxStream<'static, ObjResult<StorePath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
            self.list_starts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let produced = Arc::clone(&self.produced);
            self.inner
                .list(prefix)
                .map(move |item| {
                    produced.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    item
                })
                .boxed()
        }

        fn list_with_offset(
            &self,
            prefix: Option<&StorePath>,
            offset: &StorePath,
        ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
            self.list_starts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let produced = Arc::clone(&self.produced);
            self.inner
                .list_with_offset(prefix, offset)
                .map(move |item| {
                    produced.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    item
                })
                .boxed()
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

    fn wait_until_produced(produced: &std::sync::atomic::AtomicUsize, want: usize) {
        let started = std::time::Instant::now();
        loop {
            if produced.load(std::sync::atomic::Ordering::SeqCst) >= want {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "producer did not fill the stream buffer"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn close_returns_promptly(close: Arc<dyn ObjectStoreClose>) {
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            close.close();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("close must return after interrupting a full stream buffer");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_errors_a_full_get_body_buffer() {
        let produced = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inner = Arc::new(InMemory::new());
        inner
            .put(&Path::from("a"), "placeholder".into())
            .await
            .unwrap();
        let binding = bind_object_store(Arc::new(CountingStore {
            inner,
            produced: Arc::clone(&produced),
            list_starts: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            chunks: STREAM_PIPE_CAPACITY + 16,
        }));
        let got = binding.store.get(&Path::from("a")).await.unwrap();
        wait_until_produced(&produced, STREAM_PIPE_CAPACITY + 1);
        close_returns_promptly(Arc::clone(&binding.close));
        let mut stream = got.into_stream();
        let mut ok = 0;
        let mut closed = 0;
        while let Some(item) = stream.next().await {
            match item {
                Ok(_) => {
                    assert_eq!(closed, 0, "no items after the closed error");
                    ok += 1;
                }
                Err(err) => {
                    assert!(err.to_string().contains("closed"), "{err}");
                    closed += 1;
                }
            }
        }
        assert_eq!(
            ok, STREAM_PIPE_CAPACITY,
            "all buffered body chunks delivered"
        );
        assert_eq!(closed, 1, "consumer must see exactly one closed error");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_errors_a_full_list_buffer() {
        let produced = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inner = Arc::new(InMemory::new());
        for i in 0..(STREAM_PIPE_CAPACITY + 16) {
            inner
                .put(&Path::from(format!("o{i}")), "x".into())
                .await
                .unwrap();
        }
        let binding = bind_object_store(Arc::new(CountingStore {
            inner,
            produced: Arc::clone(&produced),
            list_starts: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            chunks: 0,
        }));
        let store = Arc::clone(&binding.store);
        let (started_tx, started_rx) = mpsc::channel();
        let (go_tx, go_rx) = tokio::sync::oneshot::channel();
        let reader = tokio::spawn(async move {
            let mut list = store.list(None);
            let first = list.next().await;
            let _ = started_tx.send(());
            let _ = go_rx.await;
            let mut items = vec![first];
            while let Some(item) = list.next().await {
                items.push(Some(item));
            }
            items
        });
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("list started");
        wait_until_produced(&produced, STREAM_PIPE_CAPACITY + 2);
        close_returns_promptly(Arc::clone(&binding.close));
        let _ = go_tx.send(());
        let items = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("list consumer is not stuck")
            .expect("list task");
        let mut ok = 0;
        let mut closed = 0;
        for item in items {
            match item.expect("list yields an item or a closed error") {
                Ok(_) => {
                    assert_eq!(closed, 0, "no items after the closed error");
                    ok += 1;
                }
                Err(err) => {
                    assert!(err.to_string().contains("closed"), "{err}");
                    closed += 1;
                }
            }
        }
        assert_eq!(
            ok,
            STREAM_PIPE_CAPACITY + 1,
            "first item plus all buffered list entries delivered"
        );
        assert_eq!(closed, 1, "list consumer must see exactly one closed error");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn list_after_close_does_not_construct_the_inner_stream() {
        let list_starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inner = Arc::new(InMemory::new());
        inner.put(&Path::from("a"), "x".into()).await.unwrap();
        let binding = bind_object_store(Arc::new(CountingStore {
            inner,
            produced: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            list_starts: Arc::clone(&list_starts),
            chunks: 0,
        }));
        binding.close.close();
        let mut list = binding.store.list(None);
        let err = list
            .next()
            .await
            .expect("closed list yields an error item")
            .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
        assert_eq!(
            list_starts.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "inner list must not be constructed after close"
        );
        let mut offset = binding.store.list_with_offset(None, &Path::from("a"));
        let err = offset
            .next()
            .await
            .expect("closed list_with_offset yields an error item")
            .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
        assert_eq!(
            list_starts.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "inner list_with_offset must not be constructed after close"
        );
    }

    /// 构造 list 流时需要 Tokio 运行时上下文的注入后端。
    #[derive(Debug)]
    struct TokioContextList {
        inner: Arc<InMemory>,
    }

    impl fmt::Display for TokioContextList {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("TokioContextList")
        }
    }

    #[async_trait]
    impl ObjectStore for TokioContextList {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjResult<PutResult> {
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
            let _ = tokio::runtime::Handle::current();
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&StorePath>,
            offset: &StorePath,
        ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
            let _ = tokio::runtime::Handle::current();
            self.inner.list_with_offset(prefix, offset)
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
    async fn list_construction_can_use_the_worker_runtime() {
        let inner = Arc::new(InMemory::new());
        inner.put(&Path::from("a"), "x".into()).await.unwrap();
        inner.put(&Path::from("b"), "y".into()).await.unwrap();
        let binding = bind_object_store(Arc::new(TokioContextList { inner }));
        let listed: Vec<_> = binding
            .store
            .list(None)
            .map(|item| {
                item.expect("list should not treat a tokio-context constructor as a clean end")
                    .location
                    .to_string()
            })
            .collect()
            .await;
        assert_eq!(listed, vec!["a".to_string(), "b".to_string()]);
        let offset: Vec<_> = binding
            .store
            .list_with_offset(None, &Path::from("a"))
            .map(|item| {
                item.expect("list_with_offset should keep the worker runtime")
                    .location
                    .to_string()
            })
            .collect()
            .await;
        assert_eq!(offset, vec!["b".to_string()]);
    }

    #[derive(Debug)]
    struct PanicAfterOneList {
        inner: Arc<InMemory>,
    }

    impl fmt::Display for PanicAfterOneList {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("PanicAfterOneList")
        }
    }

    #[async_trait]
    impl ObjectStore for PanicAfterOneList {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjResult<PutResult> {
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
            let yielded = std::sync::atomic::AtomicUsize::new(0);
            self.inner
                .list(prefix)
                .map(move |item| {
                    if yielded.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 1 {
                        panic!("list worker panic after the first item");
                    }
                    item
                })
                .boxed()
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
    async fn list_worker_panic_is_an_error_not_a_clean_end() {
        let inner = Arc::new(InMemory::new());
        inner.put(&Path::from("a"), "x".into()).await.unwrap();
        inner.put(&Path::from("b"), "y".into()).await.unwrap();
        let binding = bind_object_store(Arc::new(PanicAfterOneList { inner }));
        let mut list = binding.store.list(None);
        let first = list
            .next()
            .await
            .expect("first item is delivered")
            .expect("first item is ok");
        assert_eq!(first.location.as_ref(), "a");
        let err = list
            .next()
            .await
            .expect("worker panic yields an error item")
            .unwrap_err();
        assert!(
            err.to_string().contains("dropped") || err.to_string().contains("panic"),
            "{err}"
        );
        assert!(list.next().await.is_none());
    }

    struct PanicAfterEnd<S> {
        inner: S,
        ended: bool,
    }

    impl<S: Stream<Item = ObjResult<ObjectMeta>> + Unpin> Stream for PanicAfterEnd<S> {
        type Item = ObjResult<ObjectMeta>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Ready(None) => {
                    this.ended = true;
                    Poll::Ready(None)
                }
                other => other,
            }
        }
    }

    impl<S> Drop for PanicAfterEnd<S> {
        fn drop(&mut self) {
            if self.ended {
                panic!("stream dropped after a clean end");
            }
        }
    }

    #[derive(Debug)]
    struct PanicOnDropAfterEnd {
        inner: Arc<InMemory>,
    }

    impl fmt::Display for PanicOnDropAfterEnd {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("PanicOnDropAfterEnd")
        }
    }

    #[async_trait]
    impl ObjectStore for PanicOnDropAfterEnd {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjResult<PutResult> {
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
            Box::pin(PanicAfterEnd {
                inner: self.inner.list(prefix),
                ended: false,
            })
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
    async fn list_drop_panic_after_end_is_an_error_not_a_clean_end() {
        let inner = Arc::new(InMemory::new());
        inner.put(&Path::from("a"), "x".into()).await.unwrap();
        let binding = bind_object_store(Arc::new(PanicOnDropAfterEnd { inner }));
        let mut list = binding.store.list(None);
        let first = list
            .next()
            .await
            .expect("first item is delivered")
            .expect("first item is ok");
        assert_eq!(first.location.as_ref(), "a");
        let err = list
            .next()
            .await
            .expect("drop panic after end yields an error item")
            .unwrap_err();
        assert!(
            err.to_string().contains("dropped") || err.to_string().contains("panic"),
            "{err}"
        );
        assert!(list.next().await.is_none());
    }

    #[tokio::test]
    async fn multipart_parts_keep_call_order_if_polled_out_of_order() {
        let binding = bind_object_store(Arc::new(InMemory::new()));
        let mut upload = binding
            .store
            .put_multipart(&Path::from("part"))
            .await
            .unwrap();
        let first = upload.put_part("AAA".into());
        let second = upload.put_part("BBB".into());
        second.await.unwrap();
        first.await.unwrap();
        upload.complete().await.unwrap();
        let got = binding
            .store
            .get(&Path::from("part"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(got.as_ref(), b"AAABBB");
    }
}
