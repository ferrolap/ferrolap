//! Durable local object store: `LocalFileSystem` plus fsync and a close fence.
//!
//! Design: `docs/design/storage-layer.md` (r3.15) §4.3 and §10 S1.
//! Reads, listing, deletes, and `head` are delegated to the inner
//! `LocalFileSystem`. Writes go through a durable path: a `#<n>` staging file,
//! `sync_all` on the file, `rename` or `hard_link`, then `sync_all` on the
//! parent directory (and on the parents of any directories this write created).
//!
//! [`DurableLocalFileSystem::close`] is the object-store-side close fence. It
//! waits for in-flight operations and then rejects later ones. It does not
//! depend on the caller's runtime. This is the counterpart of the MetaStore
//! fence; it does not replace that fence. `Server::close` calls this before
//! releasing `<data_dir>/LOCK`. The `Server` Drop path does not call `close`
//! (no blocking I/O in the fallback).

use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::SystemTime;

use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::{BoxStream, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, Error as ObjError, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as ObjResult, UploadPart,
};

use ferrolap_common::{Error, Result};

const STORE_NAME: &str = "DurableLocalFileSystem";

type Hook = Arc<dyn Fn() + Send + Sync>;

/// Local object store that fsyncs files and parent directories on write.
///
/// Temporary objects use the object_store `<name>#<n>` suffix, so `list`
/// hides in-progress and crashed uploads. [`Self::close`] fences the store.
#[derive(Clone)]
pub struct DurableLocalFileSystem {
    inner: LocalFileSystem,
    root: PathBuf,
    fence: Arc<CloseFence>,
    pre_commit_hook: Arc<Mutex<Option<Hook>>>,
}

impl DurableLocalFileSystem {
    /// Create the root directory if needed and open a durable store there.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        ensure_durable_dir(root).map_err(|err| {
            Error::internal(format!(
                "create object store root {}: {err}",
                root.display()
            ))
        })?;
        let canonical = std::fs::canonicalize(root).map_err(|err| {
            Error::internal(format!(
                "canonicalize object store root {}: {err}",
                root.display()
            ))
        })?;
        let inner = LocalFileSystem::new_with_prefix(&canonical).map_err(|err| {
            Error::internal(format!(
                "open LocalFileSystem at {}: {err}",
                canonical.display()
            ))
        })?;
        Ok(Self {
            inner,
            root: canonical,
            fence: Arc::new(CloseFence::new()),
            pre_commit_hook: Arc::new(Mutex::new(None)),
        })
    }

    /// Filesystem root used as the object-store prefix (`<data_dir>/storage`).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Wait for in-flight operations, then reject later ones.
    ///
    /// Blocks the calling thread until in-flight I/O finishes, including work
    /// that outlives a cancelled request future. Open multipart uploads stay
    /// in flight until `complete`, `abort`, or drop; `close` does not abort
    /// them. The wait runs on this thread and does not need the caller's
    /// runtime. Later operations return a generic object-store error.
    /// Idempotent.
    pub fn close(&self) {
        self.fence.close();
    }

    /// Test-only hook run after the staging file is written and synced, and
    /// before `rename` / `hard_link`.
    #[doc(hidden)]
    pub fn set_pre_commit_hook(&self, hook: Option<Hook>) {
        *self
            .pre_commit_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = hook;
    }

    fn hook(&self) -> Option<Hook> {
        self.pre_commit_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn enter(&self) -> ObjResult<FenceGuard> {
        self.fence.enter()
    }
}

impl crate::ObjectStoreClose for DurableLocalFileSystem {
    fn close(&self) {
        DurableLocalFileSystem::close(self);
    }
}

impl std::fmt::Display for DurableLocalFileSystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{STORE_NAME}({})", self.root.display())
    }
}

impl std::fmt::Debug for DurableLocalFileSystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableLocalFileSystem")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStore for DurableLocalFileSystem {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjResult<PutResult> {
        if matches!(opts.mode, PutMode::Update(_)) {
            return Err(ObjError::NotImplemented {
                operation: "`put_opts` with mode `PutMode::Update`".into(),
                implementer: self.to_string(),
            });
        }
        if !opts.attributes.is_empty() {
            return Err(ObjError::NotImplemented {
                operation: "`put_opts` with `opts.attributes` specified".into(),
                implementer: self.to_string(),
            });
        }
        let path = self.inner.path_to_filesystem(location)?;
        let hook = self.hook();
        let root = self.root.clone();
        run_blocking_guarded(&self.fence, move || {
            durable_put(&path, payload, opts.mode, hook, &root)
        })
        .await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        if !opts.attributes.is_empty() {
            return Err(ObjError::NotImplemented {
                operation: "`put_multipart_opts` with `opts.attributes` specified".into(),
                implementer: self.to_string(),
            });
        }
        let dest = self.inner.path_to_filesystem(location)?;
        let hook = self.hook();
        let staged = dest.clone();
        let root = self.root.clone();
        let (file, src) = run_blocking_guarded(&self.fence, move || {
            ensure_durable_parents(&staged, &root)?;
            new_staged_upload(&staged, &root)
        })
        .await?;
        let staged = StagedPath(Some(src));
        let guard = self.enter()?;
        Ok(Box::new(DurableUpload {
            state: Arc::new(UploadState {
                dest,
                root: self.root.clone(),
                file: Mutex::new(file),
            }),
            src: Some(staged.disarm()),
            offset: 0,
            hook,
            fence: Arc::clone(&self.fence),
            guard: Some(guard),
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        let inner = self.inner.clone();
        let location = location.clone();
        block_on_guarded(&self.fence, move || async move {
            inner.get_opts(&location, options).await
        })
        .await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[std::ops::Range<u64>],
    ) -> ObjResult<Vec<bytes::Bytes>> {
        let inner = self.inner.clone();
        let location = location.clone();
        let ranges = ranges.to_vec();
        block_on_guarded(&self.fence, move || async move {
            inner.get_ranges(&location, &ranges).await
        })
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        let fence = Arc::clone(&self.fence);
        let inner = self.inner.clone();
        locations
            .map(move |location| {
                let fence = Arc::clone(&fence);
                let inner = inner.clone();
                async move {
                    let location = location?;
                    let to_delete = location.clone();
                    run_blocking_guarded(&fence, move || delete_location(&inner, &to_delete))
                        .await?;
                    Ok(location)
                }
            })
            .buffered(10)
            .boxed()
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        fenced_list_stream(&self.fence, self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        fenced_list_stream(&self.fence, self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        block_on_guarded(&self.fence, move || async move {
            inner.list_with_delimiter(prefix.as_ref()).await
        })
        .await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        let inner = self.inner.clone();
        let from = from.clone();
        let to = to.clone();
        block_on_guarded(&self.fence, move || async move {
            inner.copy_opts(&from, &to, options).await
        })
        .await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        let inner = self.inner.clone();
        let from = from.clone();
        let to = to.clone();
        block_on_guarded(&self.fence, move || async move {
            inner.rename_opts(&from, &to, options).await
        })
        .await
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

impl std::fmt::Debug for FenceGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FenceGuard")
    }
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
            return Err(closed_error());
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

fn closed_error() -> ObjError {
    ObjError::Generic {
        store: STORE_NAME,
        source: Box::new(ClosedError),
    }
}

#[derive(Debug)]
struct ClosedError;

impl std::fmt::Display for ClosedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("object store is closed")
    }
}

impl std::error::Error for ClosedError {}

fn io_error(err: io::Error) -> ObjError {
    ObjError::Generic {
        store: STORE_NAME,
        source: Box::new(err),
    }
}

async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> ObjResult<T> + Send + 'static,
) -> ObjResult<T> {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle
            .spawn_blocking(work)
            .await
            .map_err(|err| ObjError::Generic {
                store: STORE_NAME,
                source: Box::new(err),
            })?,
        Err(_) => work(),
    }
}

async fn run_blocking_guarded<T: Send + 'static>(
    fence: &Arc<CloseFence>,
    work: impl FnOnce() -> ObjResult<T> + Send + 'static,
) -> ObjResult<T> {
    let guard = fence.enter()?;
    run_blocking(move || {
        let _guard = guard;
        work()
    })
    .await
}

async fn block_on_guarded<T, F, Fut>(fence: &Arc<CloseFence>, work: F) -> ObjResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ObjResult<T>>,
{
    run_blocking_guarded(fence, move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(io_error)?
            .block_on(work())
    })
    .await
}

/// Drive a list stream on a blocking thread that holds the close fence.
///
/// The first poll admits the walk (or fails if the store is already closed).
/// The fence guard lives in the I/O job, so `close()` waits until the walk
/// finishes even if the caller drops the stream. An unpolled stream holds
/// no occupancy.
fn fenced_list_stream<T: Send + 'static>(
    fence: &Arc<CloseFence>,
    inner: BoxStream<'static, ObjResult<T>>,
) -> BoxStream<'static, ObjResult<T>> {
    let fence = Arc::clone(fence);
    let collected = async move {
        block_on_guarded(&fence, move || async move {
            inner.try_collect::<Vec<T>>().await
        })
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

struct StagedPath(Option<PathBuf>);

impl StagedPath {
    fn disarm(mut self) -> PathBuf {
        self.0.take().expect("staged path")
    }
}

impl Drop for StagedPath {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn delete_location(inner: &LocalFileSystem, location: &StorePath) -> ObjResult<()> {
    let path = inner.path_to_filesystem(location)?;
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Err(ObjError::NotFound {
            path: path.to_string_lossy().into_owned(),
            source: Box::new(err),
        }),
        Err(err) => Err(io_error(err)),
    }
}

fn durable_put(
    dest: &Path,
    payload: PutPayload,
    mode: PutMode,
    hook: Option<Hook>,
    root: &Path,
) -> ObjResult<PutResult> {
    ensure_durable_parents(dest, root)?;
    let (mut file, staging_path) = new_staged_upload(dest, root)?;
    let result = (|| {
        payload
            .iter()
            .try_for_each(|chunk| file.write_all(chunk))
            .map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        let metadata = file.metadata().map_err(io_error)?;
        let e_tag = Some(get_etag(&metadata));
        // Close the staging fd before rename, matching LocalFileSystem.
        drop(file);
        if let Some(hook) = hook.as_ref() {
            hook();
        }
        match mode {
            PutMode::Overwrite => {
                std::fs::rename(&staging_path, dest).map_err(io_error)?;
            }
            PutMode::Create => match std::fs::hard_link(&staging_path, dest) {
                Ok(()) => {
                    let _ = std::fs::remove_file(&staging_path);
                }
                Err(source) if source.kind() == ErrorKind::AlreadyExists => {
                    return Err(ObjError::AlreadyExists {
                        path: dest.to_string_lossy().into_owned(),
                        source: Box::new(source),
                    });
                }
                Err(source) => return Err(io_error(source)),
            },
            PutMode::Update(_) => unreachable!(),
        }
        fsync_ancestors_through(dest.parent().unwrap_or_else(|| Path::new(".")), root)?;
        Ok(PutResult {
            e_tag,
            version: None,
        })
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&staging_path);
    }
    result
}

fn ensure_durable_parents(file_path: &Path, root: &Path) -> ObjResult<()> {
    let parent = match file_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    ensure_durable_dir(parent)?;
    fsync_ancestors_through(parent, root)
}

/// Create `dir` and any missing ancestors, then fsync each parent so the
/// directory entry is durable. Before creating children, persist the first
/// existing ancestor's dirent and every ancestor above it, so a concurrent
/// opener that created several levels cannot leave an unsynced parent.
fn ensure_durable_dir(dir: &Path) -> ObjResult<()> {
    let mut missing = Vec::new();
    let mut current = Some(dir);
    let mut existing_ancestor: Option<PathBuf> = None;
    while let Some(path) = current {
        if path.as_os_str().is_empty() {
            break;
        }
        match std::fs::metadata(path) {
            Ok(meta) if meta.is_dir() => {
                existing_ancestor = Some(path.to_path_buf());
                break;
            }
            Ok(_) => {
                return Err(io_error(io::Error::new(
                    ErrorKind::AlreadyExists,
                    format!("{} exists and is not a directory", path.display()),
                )));
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                missing.push(path.to_path_buf());
                current = path.parent();
            }
            Err(err) => return Err(io_error(err)),
        }
    }
    // Persist dirents of the first existing ancestor and everything above
    // it first. Otherwise a later opener that only sees the already-created
    // child (e.g. `data/storage`) can return before `data` itself is durable.
    if let Some(existing) = existing_ancestor.as_ref() {
        fsync_dirent_chain(existing)?;
    } else {
        fsync_dir(Path::new("."))?;
    }
    for path in missing.iter().rev() {
        match std::fs::create_dir(path) {
            Ok(()) => fsync_parent(path)?,
            Err(err) if err.kind() == ErrorKind::AlreadyExists => fsync_parent(path)?,
            Err(err) => return Err(io_error(err)),
        }
    }
    let stop = existing_ancestor.unwrap_or_else(|| PathBuf::from("."));
    fsync_ancestors_through(dir, &stop)
}

/// fsync every parent of `path`, including the filesystem root when it is a
/// parent. The immediate parent must succeed; further ancestors stop the walk
/// on a permission error so a search-only intermediate (for example `/srv`)
/// does not make a reachable store unopenable.
fn fsync_dirent_chain(path: &Path) -> ObjResult<()> {
    let mut current = if path.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        path.to_path_buf()
    };
    let mut required = true;
    loop {
        let parent = match current.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => return fsync_dir(Path::new(".")),
        };
        match fsync_dir_io(&parent) {
            Ok(()) => {}
            Err(err) if !required && is_permission_denied(&err) => break,
            Err(err) => return Err(io_error(err)),
        }
        if parent == Path::new("/") {
            break;
        }
        current = parent;
        required = false;
    }
    Ok(())
}

fn is_permission_denied(err: &io::Error) -> bool {
    err.kind() == ErrorKind::PermissionDenied
}

/// fsync `start` and every ancestor through `root` (inclusive), so directory
/// entries created by a concurrent writer are also persisted.
fn fsync_ancestors_through(start: &Path, root: &Path) -> ObjResult<()> {
    let mut current = if start.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        start.to_path_buf()
    };
    let root = if root.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        root.to_path_buf()
    };
    loop {
        fsync_dir(&current)?;
        if current == root {
            break;
        }
        match current.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => current = parent.to_path_buf(),
            _ => {
                if root == Path::new(".") {
                    fsync_dir(Path::new("."))?;
                }
                break;
            }
        }
    }
    Ok(())
}

fn fsync_parent(path: &Path) -> ObjResult<()> {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => fsync_dir(parent),
        _ => fsync_dir(Path::new(".")),
    }
}

fn new_staged_upload(base: &Path, root: &Path) -> ObjResult<(File, PathBuf)> {
    let mut suffix = 1;
    loop {
        let path = staged_upload_path(base, suffix);
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => return Ok((file, path)),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => suffix += 1,
            Err(err) if err.kind() == ErrorKind::NotFound => ensure_durable_parents(&path, root)?,
            Err(err) => return Err(io_error(err)),
        }
    }
}

fn staged_upload_path(dest: &Path, suffix: u64) -> PathBuf {
    let mut staging = dest.as_os_str().to_owned();
    staging.push("#");
    staging.push(suffix.to_string());
    PathBuf::from(staging)
}

fn fsync_dir(path: &Path) -> ObjResult<()> {
    fsync_dir_io(path).map_err(io_error)
}

fn fsync_dir_io(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn get_etag(metadata: &std::fs::Metadata) -> String {
    let inode = get_inode(metadata);
    let size = metadata.len();
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|mtime| mtime.duration_since(SystemTime::UNIX_EPOCH).ok())
        .unwrap_or_default()
        .as_micros();
    format!("{inode:x}-{mtime:x}-{size:x}")
}

#[cfg(unix)]
fn get_inode(metadata: &std::fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::ino(metadata)
}

#[cfg(not(unix))]
fn get_inode(_metadata: &std::fs::Metadata) -> u64 {
    0
}

#[derive(Debug)]
struct UploadState {
    dest: PathBuf,
    root: PathBuf,
    file: Mutex<File>,
}

struct DurableUpload {
    state: Arc<UploadState>,
    src: Option<PathBuf>,
    offset: u64,
    hook: Option<Hook>,
    fence: Arc<CloseFence>,
    guard: Option<FenceGuard>,
}

impl std::fmt::Debug for DurableUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableUpload")
            .field("dest", &self.state.dest)
            .field("src", &self.src)
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for DurableUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let offset = self.offset;
        self.offset += data.content_length() as u64;
        let state = Arc::clone(&self.state);
        let fence = Arc::clone(&self.fence);
        Box::pin(async move {
            run_blocking_guarded(&fence, move || {
                let mut file = state.file.lock().unwrap_or_else(PoisonError::into_inner);
                file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
                data.iter()
                    .try_for_each(|chunk| file.write_all(chunk))
                    .map_err(io_error)?;
                Ok(())
            })
            .await
        })
    }

    async fn complete(&mut self) -> ObjResult<PutResult> {
        // Transfer the upload's existing occupancy. Do not call enter(): close()
        // may already have set `closed` and be waiting for this upload.
        let io_guard = self.guard.take().ok_or(ObjError::Generic {
            store: STORE_NAME,
            source: Box::new(io::Error::other("upload aborted")),
        })?;
        let src = self.src.take().ok_or(ObjError::Generic {
            store: STORE_NAME,
            source: Box::new(io::Error::other("upload aborted")),
        })?;
        let state = Arc::clone(&self.state);
        let hook = self.hook.clone();
        run_blocking(move || {
            let _io_guard = io_guard;
            let file = state.file.lock().unwrap_or_else(PoisonError::into_inner);
            file.sync_all().map_err(io_error)?;
            let metadata = file.metadata().map_err(io_error)?;
            drop(file);
            if let Some(hook) = hook {
                hook();
            }
            std::fs::rename(&src, &state.dest).map_err(io_error)?;
            fsync_ancestors_through(
                state.dest.parent().unwrap_or_else(|| Path::new(".")),
                &state.root,
            )?;
            Ok(PutResult {
                e_tag: Some(get_etag(&metadata)),
                version: None,
            })
        })
        .await
    }

    async fn abort(&mut self) -> ObjResult<()> {
        let io_guard = self.guard.take().ok_or(ObjError::Generic {
            store: STORE_NAME,
            source: Box::new(io::Error::other("upload aborted")),
        })?;
        let src = self.src.take().ok_or(ObjError::Generic {
            store: STORE_NAME,
            source: Box::new(io::Error::other("upload aborted")),
        })?;
        run_blocking(move || {
            let _io_guard = io_guard;
            std::fs::remove_file(&src).map_err(io_error)?;
            Ok(())
        })
        .await
    }
}

impl Drop for DurableUpload {
    fn drop(&mut self) {
        let guard = self.guard.take();
        if let Some(src) = self.src.take() {
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => {
                    drop(handle.spawn_blocking(move || {
                        let _guard = guard;
                        let _ = std::fs::remove_file(src);
                    }));
                }
                Err(_) => {
                    let _guard = guard;
                    let _ = std::fs::remove_file(src);
                }
            }
        }
    }
}
