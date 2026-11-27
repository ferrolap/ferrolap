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
//! fence; it does not replace that fence and is not wired into `Server` drop
//! in this change.

use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::SystemTime;

use async_trait::async_trait;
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
        std::fs::create_dir_all(root).map_err(|err| {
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
    /// Blocks the calling thread until operations that already entered the
    /// fence finish. They may run on blocking threads and do not need the
    /// caller's runtime. Later operations return a generic object-store error.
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
        let _guard = self.enter()?;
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
        run_blocking(move || durable_put(&path, payload, opts.mode, hook)).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        let guard = self.enter()?;
        if !opts.attributes.is_empty() {
            return Err(ObjError::NotImplemented {
                operation: "`put_multipart_opts` with `opts.attributes` specified".into(),
                implementer: self.to_string(),
            });
        }
        let dest = self.inner.path_to_filesystem(location)?;
        let hook = self.hook();
        let staged = dest.clone();
        let (file, src) = run_blocking(move || {
            ensure_durable_parents(&staged)?;
            new_staged_upload(&staged)
        })
        .await?;
        Ok(Box::new(DurableUpload {
            state: Arc::new(UploadState {
                dest,
                file: Mutex::new(file),
            }),
            src: Some(src),
            offset: 0,
            hook,
            _guard: guard,
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        let _guard = self.enter()?;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[std::ops::Range<u64>],
    ) -> ObjResult<Vec<bytes::Bytes>> {
        let _guard = self.enter()?;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        let guard = match self.enter() {
            Ok(guard) => guard,
            Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
        };
        let inner = self.inner.delete_stream(locations);
        inner
            .map(move |item| {
                let _ = &guard;
                item
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        let guard = match self.enter() {
            Ok(guard) => guard,
            Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
        };
        self.inner
            .list(prefix)
            .map(move |item| {
                let _ = &guard;
                item
            })
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        let guard = match self.enter() {
            Ok(guard) => guard,
            Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
        };
        self.inner
            .list_with_offset(prefix, offset)
            .map(move |item| {
                let _ = &guard;
                item
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
        let _guard = self.enter()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        let _guard = self.enter()?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        let _guard = self.enter()?;
        self.inner.rename_opts(from, to, options).await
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

fn durable_put(
    dest: &Path,
    payload: PutPayload,
    mode: PutMode,
    hook: Option<Hook>,
) -> ObjResult<PutResult> {
    ensure_durable_parents(dest)?;
    let (mut file, staging_path) = new_staged_upload(dest)?;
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
        if let Some(parent) = dest.parent() {
            fsync_dir(parent)?;
        }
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

fn ensure_durable_parents(file_path: &Path) -> ObjResult<()> {
    let mut missing = Vec::new();
    let mut dir = file_path.parent();
    while let Some(current) = dir {
        if current.as_os_str().is_empty() {
            break;
        }
        match std::fs::metadata(current) {
            Ok(meta) if meta.is_dir() => break,
            Ok(_) => {
                return Err(io_error(io::Error::new(
                    ErrorKind::AlreadyExists,
                    format!("{} exists and is not a directory", current.display()),
                )));
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                missing.push(current.to_path_buf());
                dir = current.parent();
            }
            Err(err) => return Err(io_error(err)),
        }
    }
    for dir in missing.iter().rev() {
        match std::fs::create_dir(dir) {
            Ok(()) => {
                if let Some(parent) = dir.parent()
                    && !parent.as_os_str().is_empty()
                {
                    fsync_dir(parent)?;
                }
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => return Err(io_error(err)),
        }
    }
    Ok(())
}

fn new_staged_upload(base: &Path) -> ObjResult<(File, PathBuf)> {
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
            Err(err) if err.kind() == ErrorKind::NotFound => ensure_durable_parents(&path)?,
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
    #[cfg(unix)]
    {
        let dir = File::open(path).map_err(io_error)?;
        dir.sync_all().map_err(io_error)?;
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
    file: Mutex<File>,
}

struct DurableUpload {
    state: Arc<UploadState>,
    src: Option<PathBuf>,
    offset: u64,
    hook: Option<Hook>,
    _guard: FenceGuard,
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
        Box::pin(run_blocking(move || {
            let mut file = state.file.lock().unwrap_or_else(PoisonError::into_inner);
            file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
            data.iter()
                .try_for_each(|chunk| file.write_all(chunk))
                .map_err(io_error)?;
            Ok(())
        }))
    }

    async fn complete(&mut self) -> ObjResult<PutResult> {
        let src = self.src.take().ok_or(ObjError::Generic {
            store: STORE_NAME,
            source: Box::new(io::Error::other("upload aborted")),
        })?;
        let state = Arc::clone(&self.state);
        let hook = self.hook.clone();
        run_blocking(move || {
            let file = state.file.lock().unwrap_or_else(PoisonError::into_inner);
            file.sync_all().map_err(io_error)?;
            let metadata = file.metadata().map_err(io_error)?;
            drop(file);
            if let Some(hook) = hook {
                hook();
            }
            std::fs::rename(&src, &state.dest).map_err(io_error)?;
            if let Some(parent) = state.dest.parent() {
                fsync_dir(parent)?;
            }
            Ok(PutResult {
                e_tag: Some(get_etag(&metadata)),
                version: None,
            })
        })
        .await
    }

    async fn abort(&mut self) -> ObjResult<()> {
        let src = self.src.take().ok_or(ObjError::Generic {
            store: STORE_NAME,
            source: Box::new(io::Error::other("upload aborted")),
        })?;
        run_blocking(move || {
            std::fs::remove_file(&src).map_err(io_error)?;
            Ok(())
        })
        .await
    }
}

impl Drop for DurableUpload {
    fn drop(&mut self) {
        if let Some(src) = self.src.take() {
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => {
                    drop(handle.spawn_blocking(move || std::fs::remove_file(src)));
                }
                Err(_) => {
                    let _ = std::fs::remove_file(src);
                }
            }
        }
    }
}
