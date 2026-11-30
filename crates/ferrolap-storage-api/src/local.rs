//! Durable local object store: `LocalFileSystem` plus fsync and a close fence.
//!
//! Design: `docs/design/storage-layer.md` (r3.15) §4.3 and §10 S1.
//! Reads, listing, deletes, and `head` are delegated to the inner
//! `LocalFileSystem`. Writes go through a durable path: a `#<n>` staging file,
//! `sync_all` on the file, `rename` or `hard_link`, then `sync_all` on the
//! parent directory (and on the parents of any directories this write created).
//!
//! [`DurableLocalFileSystem::close`] 是对象存储侧的关闭栅栏：等待在途操作
//! 结束后拒绝后续操作，且不依赖调用方运行时。这是 MetaStore 栅栏的对应物，
//! 并不取代它。`Server::close` 在释放 `<data_dir>/LOCK` 之前调用它；
//! `Server` 的 Drop 兜底路径不调用 `close`（不做阻塞 I/O）。

use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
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

use crate::store_close::{CloseFence, get_opts_with_fenced_body, pipe_stream};
use ferrolap_common::{Error, Result};

const STORE_NAME: &str = "DurableLocalFileSystem";

type Hook = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
struct DurableHooks {
    pre_fsync: Option<Hook>,
    pre_commit: Option<Hook>,
    post_commit: Option<Hook>,
    pre_parent_fsync: Option<Hook>,
}

impl DurableHooks {
    fn run(hook: &Option<Hook>) {
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// Local object store that fsyncs files and parent directories on write.
///
/// Temporary objects use the object_store `<name>#<n>` suffix, so `list`
/// hides in-progress and crashed uploads. [`Self::close`] fences the store.
#[derive(Clone)]
pub struct DurableLocalFileSystem {
    inner: LocalFileSystem,
    root: PathBuf,
    /// Unix 上打开时绑定的根目录句柄，收集残留时从该句柄起步。
    /// 非 Unix 无法用普通文件 API 打开目录，保持 `None`，不因此拒绝打开本地存储。
    root_dir: Option<Arc<File>>,
    fence: Arc<CloseFence>,
    hooks: Arc<Mutex<DurableHooks>>,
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
            root: canonical.clone(),
            root_dir: open_root_directory(&canonical)?,
            fence: Arc::new(CloseFence::new(STORE_NAME)),
            hooks: Arc::new(Mutex::new(DurableHooks::default())),
        })
    }

    /// Filesystem root used as the object-store prefix (`<data_dir>/storage`).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// 打开时绑定的根目录句柄，供 `#<n>` 残留收集与本地 GC 使用。
    pub(crate) fn root_dir(&self) -> Option<&File> {
        self.root_dir.as_deref()
    }

    /// 当前根路径（跟随链接）是否仍指向打开时绑定的目录。
    ///
    /// 根路径被换成另一个真实目录时返回 `false`，避免按路径列举、按句柄删除。
    pub(crate) fn root_binding_matches_path(&self) -> bool {
        let Some(dir) = self.root_dir() else {
            return false;
        };
        let Ok(fd_meta) = dir.metadata() else {
            return false;
        };
        let Ok(path_meta) = std::fs::metadata(self.root()) else {
            return false;
        };
        get_dev(&fd_meta) != 0
            && get_dev(&fd_meta) == get_dev(&path_meta)
            && get_inode(&fd_meta) == get_inode(&path_meta)
    }

    /// 等待在途操作结束后，拒绝后续操作。
    ///
    /// 阻塞当前线程，直到在途 I/O 结束，包括已取消请求留下的工作。关闭只等待
    /// 已开始的分片操作；闲置的分片句柄不占用栅栏，`close` 不等待它们结束，
    /// 也不对目录做 `#<n>` 清扫。终止责任在句柄所有者于结束时 abort 或 Drop。
    /// 等待在本线程上进行，不依赖调用方运行时。后续操作（包括对闲置句柄调用
    /// `complete` / `put_part`）必须失败，且不得把暂存发布为正式对象。可重复调用。
    pub fn close(&self) {
        self.fence.close();
    }

    /// Test-only hook run after the staging file is written and synced, and
    /// before `rename` / `hard_link`.
    #[doc(hidden)]
    pub fn set_pre_commit_hook(&self, hook: Option<Hook>) {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pre_commit = hook;
    }

    /// Test-only hook run after staging bytes are written and before `sync_all`.
    #[doc(hidden)]
    pub fn set_pre_fsync_hook(&self, hook: Option<Hook>) {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pre_fsync = hook;
    }

    /// Test-only hook run after `rename` / `hard_link` and before parent-directory fsync.
    #[doc(hidden)]
    pub fn set_post_commit_hook(&self, hook: Option<Hook>) {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .post_commit = hook;
    }

    /// Test-only hook run immediately before the parent-directory fsync.
    #[doc(hidden)]
    pub fn set_pre_parent_fsync_hook(&self, hook: Option<Hook>) {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pre_parent_fsync = hook;
    }

    fn hooks(&self) -> DurableHooks {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl crate::ObjectStoreClose for DurableLocalFileSystem {
    fn close(&self) {
        DurableLocalFileSystem::close(self);
    }

    fn reject_new(&self) {
        self.fence.reject_new();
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
        let hooks = self.hooks();
        let root = self.root.clone();
        run_blocking_guarded(&self.fence, move || {
            durable_put(&path, payload, opts.mode, hooks, &root)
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
        let hook = self.hooks();
        let staged = dest.clone();
        let root = self.root.clone();
        let (file, staged) = run_blocking_guarded(&self.fence, move || {
            ensure_durable_parents(&staged, &root)?;
            let (file, src) = new_staged_upload(&staged, &root)?;
            Ok((file, StagedPath(Some(src))))
        })
        .await?;
        Ok(Box::new(DurableUpload {
            state: Arc::new(UploadState {
                dest,
                root: self.root.clone(),
                file: Mutex::new(file),
            }),
            src: Arc::new(Mutex::new(Some(staged.disarm()))),
            offset: 0,
            hook,
            fence: Arc::clone(&self.fence),
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        let inner = self.inner.clone();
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
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        pipe_stream(Arc::clone(&self.fence), move || inner.list(prefix.as_ref()))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        let offset = offset.clone();
        pipe_stream(Arc::clone(&self.fence), move || {
            inner.list_with_offset(prefix.as_ref(), &offset)
        })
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
        let root = self.root.clone();
        let from = from.clone();
        let to = to.clone();
        block_on_guarded(&self.fence, move || async move {
            inner.copy_opts(&from, &to, options).await?;
            persist_copied_or_renamed(&inner, &from, &to, &root, false)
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
        let root = self.root.clone();
        let from = from.clone();
        let to = to.clone();
        block_on_guarded(&self.fence, move || async move {
            inner.rename_opts(&from, &to, options).await?;
            persist_copied_or_renamed(&inner, &from, &to, &root, true)
        })
        .await
    }
}

/// 复制或改名完成后，把目标文件和相关目录项刷盘，与 `durable_put` 对齐。
/// `renamed` 为真且源、目标不在同一目录时，还要同步源目录。
fn persist_copied_or_renamed(
    inner: &LocalFileSystem,
    from: &StorePath,
    to: &StorePath,
    root: &Path,
    renamed: bool,
) -> ObjResult<()> {
    let dest = inner.path_to_filesystem(to)?;
    if dest.is_file() {
        let file = std::fs::File::open(&dest).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
    }
    fsync_ancestors_through(dest.parent().unwrap_or_else(|| Path::new(".")), root)?;
    if renamed {
        let src = inner.path_to_filesystem(from)?;
        let src_parent = src.parent().unwrap_or_else(|| Path::new("."));
        let dest_parent = dest.parent().unwrap_or_else(|| Path::new("."));
        if src_parent != dest_parent {
            fsync_ancestors_through(src_parent, root)?;
        }
    }
    Ok(())
}

fn io_error(err: io::Error) -> ObjError {
    ObjError::Generic {
        store: STORE_NAME,
        source: Box::new(err),
    }
}

async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> ObjResult<T> + Send + 'static,
) -> ObjResult<T> {
    // 持有栅栏的工作走独立线程，不占用调用方运行时的阻塞线程池，
    // 避免同步 close 与池内任务互相等待。
    if tokio::runtime::Handle::try_current().is_err() {
        return work();
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    thread::Builder::new()
        .name("ferrolap-local-store".to_owned())
        .spawn(move || {
            let _ = tx.send(work());
        })
        .map_err(io_error)?;
    rx.await.map_err(|_| ObjError::Generic {
        store: STORE_NAME,
        source: Box::new(io::Error::other("local store worker dropped")),
    })?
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

#[derive(Debug)]
struct StagingIdentity {
    path: PathBuf,
    dev: u64,
    inode: u64,
    /// 一直持有原文件描述符，避免异步 Drop 期间 inode 被回收后误匹配新文件。
    keep_open: Option<File>,
}

fn staging_from_file(path: PathBuf, file: &File) -> StagingIdentity {
    file.metadata()
        .map(|meta| {
            let mut staging = staging_from_meta(path.clone(), &meta);
            staging.keep_open = file.try_clone().ok();
            staging
        })
        .unwrap_or(StagingIdentity {
            path,
            dev: 0,
            inode: 0,
            keep_open: None,
        })
}

#[cfg(test)]
fn staging_from_path(path: PathBuf) -> StagingIdentity {
    path.symlink_metadata()
        .map(|meta| {
            let mut staging = staging_from_meta(path.clone(), &meta);
            staging.keep_open = File::open(&path).ok();
            staging
        })
        .unwrap_or(StagingIdentity {
            path,
            dev: 0,
            inode: 0,
            keep_open: None,
        })
}

fn staging_from_meta(path: PathBuf, meta: &std::fs::Metadata) -> StagingIdentity {
    StagingIdentity {
        path,
        dev: get_dev(meta),
        inode: get_inode(meta),
        keep_open: None,
    }
}

fn same_staging(staging: &StagingIdentity, meta: &std::fs::Metadata) -> bool {
    // 只比较设备号与 inode。长度和 mtime 会随写入变化，不能纳入身份。
    staging.inode != 0
        && meta.is_file()
        && get_dev(meta) == staging.dev
        && get_inode(meta) == staging.inode
}

/// 只删除仍是本句柄所创建 inode 的暂存。路径已被 GC 清掉并被新上传复用时不得删除。
/// `keep_open` 使核验期间原 inode 不被回收。非 Unix 没有稳定 inode，退回按路径删除。
fn unlink_own_staging(staging: &StagingIdentity) {
    let _keep = staging.keep_open.as_ref();
    if staging.inode == 0 {
        // Unix 在无法取得稳定身份时宁可不删。非 Unix 没有稳定 inode，只能按路径尽力删除。
        #[cfg(not(unix))]
        {
            let _ = std::fs::remove_file(&staging.path);
        }
        return;
    }
    match staging.path.symlink_metadata() {
        Ok(meta) if same_staging(staging, &meta) => {
            let _ = std::fs::remove_file(&staging.path);
        }
        _ => {}
    }
}

fn open_root_directory(canonical: &Path) -> Result<Option<Arc<File>>> {
    #[cfg(unix)]
    {
        let root_dir = File::open(canonical).map_err(|err| {
            Error::internal(format!(
                "open object store root directory {}: {err}",
                canonical.display()
            ))
        })?;
        if !root_dir
            .metadata()
            .map(|meta| meta.is_dir())
            .unwrap_or(false)
        {
            return Err(Error::internal(format!(
                "object store root is not a directory: {}",
                canonical.display()
            )));
        }
        Ok(Some(Arc::new(root_dir)))
    }
    #[cfg(not(unix))]
    {
        // 与 Q8 一致：非 Unix 不绑定根目录句柄，暂存列举走路径回退。
        // S4 本地清扫在这些平台另行跳过并保留墓碑。
        let _ = canonical;
        Ok(None)
    }
}

struct StagedPath(Option<StagingIdentity>);

impl StagedPath {
    fn disarm(mut self) -> StagingIdentity {
        self.0.take().expect("staged path")
    }

    fn take(&mut self) -> Option<StagingIdentity> {
        self.0.take()
    }
}

impl Drop for StagedPath {
    fn drop(&mut self) {
        if let Some(staging) = self.0.take() {
            unlink_own_staging(&staging);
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
    hooks: DurableHooks,
    root: &Path,
) -> ObjResult<PutResult> {
    ensure_durable_parents(dest, root)?;
    let (mut file, staging) = new_staged_upload(dest, root)?;
    let staging_path = staging.path.clone();
    let result = (|| {
        payload
            .iter()
            .try_for_each(|chunk| file.write_all(chunk))
            .map_err(io_error)?;
        DurableHooks::run(&hooks.pre_fsync);
        file.sync_all().map_err(io_error)?;
        let metadata = file.metadata().map_err(io_error)?;
        let e_tag = Some(get_etag(&metadata));
        // Close the staging fd before rename, matching LocalFileSystem.
        drop(file);
        DurableHooks::run(&hooks.pre_commit);
        match mode {
            PutMode::Overwrite => {
                std::fs::rename(&staging_path, dest).map_err(io_error)?;
            }
            PutMode::Create => match std::fs::hard_link(&staging_path, dest) {
                Ok(()) => {
                    unlink_own_staging(&staging);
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
        DurableHooks::run(&hooks.post_commit);
        DurableHooks::run(&hooks.pre_parent_fsync);
        fsync_ancestors_through(dest.parent().unwrap_or_else(|| Path::new(".")), root)?;
        Ok(PutResult {
            e_tag,
            version: None,
        })
    })();
    if result.is_err() {
        unlink_own_staging(&staging);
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

static NEXT_STAGED_SUFFIX: AtomicU64 = AtomicU64::new(0);

fn next_staging_suffix() -> u64 {
    if NEXT_STAGED_SUFFIX.load(Ordering::Relaxed) == 0 {
        let seed = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|duration| duration.as_micros() as u64)
            .unwrap_or(1)
            .max(1);
        let _ = NEXT_STAGED_SUFFIX.compare_exchange(0, seed, Ordering::Relaxed, Ordering::Relaxed);
    }
    NEXT_STAGED_SUFFIX.fetch_add(1, Ordering::Relaxed)
}

fn new_staged_upload(base: &Path, root: &Path) -> ObjResult<(File, StagingIdentity)> {
    // 编号从进程启动时刻起单调递增，避免新进程从 1 起号，复用上一进程
    // 尚未 Drop 的路径，从而被旧句柄误删或误发布。
    loop {
        let suffix = next_staging_suffix();
        let path = staged_upload_path(base, suffix);
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => {
                let staging = staging_from_file(path, &file);
                return Ok((file, staging));
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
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

#[cfg(unix)]
fn get_dev(metadata: &std::fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::dev(metadata)
}

#[cfg(not(unix))]
fn get_dev(_metadata: &std::fs::Metadata) -> u64 {
    0
}

pub(crate) fn metadata_dev_ino(metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    let dev = get_dev(metadata);
    let ino = get_inode(metadata);
    (dev != 0).then_some((dev, ino))
}

#[derive(Debug)]
struct UploadState {
    dest: PathBuf,
    root: PathBuf,
    file: Mutex<File>,
}

struct DurableUpload {
    state: Arc<UploadState>,
    src: Arc<Mutex<Option<StagingIdentity>>>,
    offset: u64,
    hook: DurableHooks,
    fence: Arc<CloseFence>,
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
        // 先取得暂存路径的独占所有权，再准入并启动后台任务。
        // 清理守卫覆盖排队、执行和结果交付：调用方取消或 complete 失败时
        // 都尽力删除未发布的暂存文件。
        let src = self
            .src
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| ObjError::Generic {
                store: STORE_NAME,
                source: Box::new(io::Error::other("upload aborted")),
            })?;
        let guard = match self.fence.enter() {
            Ok(guard) => guard,
            Err(err) => {
                // 失败的 complete 须尽力删除未发布暂存，不把清理权放回句柄。
                unlink_own_staging(&src);
                return Err(err);
            }
        };
        let state = Arc::clone(&self.state);
        let hook = self.hook.clone();
        let mut staged = StagedPath(Some(src));
        let (result, mut leftover) = run_blocking(move || {
            let _guard = guard;
            let work = (|| {
                let file = state.file.lock().unwrap_or_else(PoisonError::into_inner);
                DurableHooks::run(&hook.pre_fsync);
                file.sync_all().map_err(io_error)?;
                let metadata = file.metadata().map_err(io_error)?;
                drop(file);
                DurableHooks::run(&hook.pre_commit);
                let src = staged
                    .take()
                    .ok_or_else(|| io_error(io::Error::other("upload aborted")))?;
                match std::fs::rename(&src.path, &state.dest) {
                    Ok(()) => {}
                    Err(err) => {
                        staged = StagedPath(Some(src));
                        return Err(io_error(err));
                    }
                }
                DurableHooks::run(&hook.post_commit);
                DurableHooks::run(&hook.pre_parent_fsync);
                fsync_ancestors_through(
                    state.dest.parent().unwrap_or_else(|| Path::new(".")),
                    &state.root,
                )?;
                Ok(PutResult {
                    e_tag: Some(get_etag(&metadata)),
                    version: None,
                })
            })();
            Ok((work, staged))
        })
        .await?;
        if let Some(staging) = leftover.take() {
            // 同步或发布失败：立刻尽力删除，不把清理权放回句柄。
            unlink_own_staging(&staging);
        }
        result
    }

    async fn abort(&mut self) -> ObjResult<()> {
        let src = self
            .src
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| ObjError::Generic {
                store: STORE_NAME,
                source: Box::new(io::Error::other("upload aborted")),
            })?;
        let src_slot = Arc::clone(&self.src);
        let guard = match self.fence.enter() {
            Ok(guard) => guard,
            Err(err) => {
                unlink_own_staging(&src);
                if !src.path.exists() {
                    return Ok(());
                }
                return Err(err);
            }
        };
        let mut staged = StagedPath(Some(src));
        let (result, mut leftover) = run_blocking(move || {
            let _guard = guard;
            let work = (|| {
                let src = staged
                    .take()
                    .ok_or_else(|| io_error(io::Error::other("upload aborted")))?;
                unlink_own_staging(&src);
                if !src.path.exists() {
                    Ok(())
                } else {
                    staged = StagedPath(Some(src));
                    Err(io_error(io::Error::other("failed to delete staging file")))
                }
            })();
            Ok((work, staged))
        })
        .await?;
        if let Some(path) = leftover.take() {
            *src_slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(path);
        }
        result
    }
}

impl Drop for DurableUpload {
    fn drop(&mut self) {
        // 闲置句柄不占用栅栏。Drop 只尽力删除本句柄未发布的暂存，不得发布，
        // 也不得删除其它上传的文件。进程崩溃或泄漏留下的 `#<n>` 由 §5.7 GC 清理。
        let src = self
            .src
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut src) = src {
            if src.keep_open.is_none()
                && let Ok(file) = self.state.file.lock()
            {
                src.keep_open = file.try_clone().ok();
            }
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => {
                    drop(handle.spawn_blocking(move || {
                        unlink_own_staging(&src);
                    }));
                }
                Err(_) => {
                    unlink_own_staging(&src);
                }
            }
        }
    }
}

#[cfg(test)]
mod staged_path_tests {
    use super::StagedPath;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn staging_file(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-staged-{tag}-{}-{nanos}",
            std::process::id()
        ));
        fs::write(&path, b"payload").unwrap();
        path
    }

    fn staged(path: PathBuf) -> StagedPath {
        StagedPath(Some(super::staging_from_path(path)))
    }

    fn drop_unstarted_work(path: PathBuf) {
        // 模拟 complete / abort 在提交后台任务前就把守卫放进闭包，
        // 任务尚未开始就被丢弃时，未发布的暂存文件仍会被删除。
        let work = {
            let mut staged = staged(path);
            move || {
                let _ = staged.take();
                Ok::<(), ()>(())
            }
        };
        drop(work);
    }

    #[test]
    fn dropping_an_unstarted_complete_closure_deletes_the_staging_file() {
        let path = staging_file("complete");
        drop_unstarted_work(path.clone());
        assert!(
            !path.exists(),
            "unstarted complete must delete the staging file"
        );
    }

    #[test]
    fn dropping_an_unstarted_abort_closure_deletes_the_staging_file() {
        let path = staging_file("abort");
        drop_unstarted_work(path.clone());
        assert!(
            !path.exists(),
            "unstarted abort must delete the staging file"
        );
    }

    // 身份核验依赖设备号与 inode，仅在 Unix 上可验证同路径复用后不误删。
    #[cfg(unix)]
    #[test]
    fn late_drop_does_not_delete_reused_staging_path() {
        let path = staging_file("reuse");
        // 先打开原文件再删路径，避免 inode 被立即回收后与新文件相同。
        let original = fs::File::open(&path).unwrap();
        let old = staged(path.clone());
        fs::remove_file(&path).unwrap();
        fs::write(&path, b"other-upload").unwrap();
        drop(old);
        assert_eq!(
            fs::read(&path).unwrap(),
            b"other-upload",
            "迟到 Drop 不得删除已复用同一路径的新上传暂存"
        );
        drop(original);
        fs::remove_file(&path).ok();
    }
}
