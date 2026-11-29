//! 泄漏的 `#<n>` 暂存清理（存储设计 §5.7）。
//!
//! `LocalFileSystem::list` 会隐藏 `<名>#<数字>` 临时文件，因此本模块对本地
//! 存储根做目录遍历。年龄按 `last_modified`（本机 mtime）计算，再减去
//! `gc_clock_skew_margin`；超过 `orphan_grace_period`、且不满足
//! `mtime + margin >= oldest_active_start` 的残留才删除。memory 后端没有磁盘
//! `#<n>`，调用方不挂接本地存储时为空操作。

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use ferrolap_common::{Error, Result};

use crate::DurableLocalFileSystem;

/// 一轮 `#<n>` 残留收集的计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StagedOrphanGcStats {
    /// 扫到的 `#<n>` 文件数。
    pub scanned: usize,
    /// 已删除的文件数。
    pub deleted: usize,
    /// 因未过宽限期或在途事务保护而保留的文件数。
    pub retained: usize,
    /// 列举元数据或删除失败、本轮跳过的文件数。
    pub failed: usize,
}

/// 文件名是否匹配本轮要清理的 `<名>#<数字>` 暂存约定。
///
/// 与 `object_store` 0.13.2 隐藏规则一致的部分是：文件名中第一个 `#` 之后为
/// 非空纯数字后缀。另外要求 `#` 之前的对象名非空，以免把根下的 `#1` 这类
/// 其它文件当成上传暂存删除。
pub fn is_unpublished_staging_name(name: &str) -> bool {
    match name.split_once('#') {
        Some((prefix, suffix)) if !prefix.is_empty() && !suffix.is_empty() => {
            suffix.as_bytes().iter().all(|b| b.is_ascii_digit())
        }
        _ => false,
    }
}

/// 按 §5.7 判断一条 `#<n>` 残留是否应删除。
///
/// `modified` 作为创建时间（解析不出 UUIDv7 时回退到 `last_modified`）。
/// 年龄 = `now − modified − margin`；仅当年龄超过 `grace`，且不满足
/// `modified + margin >= oldest_active_start` 时返回 `true`。
/// `oldest_active_start` 为 `None`（当前没有 `PREPARE` 事务）时只检查宽限期。
/// 时钟回拨或 `modified` 在未来时年龄视为未超过宽限期，予以保留。
pub fn should_collect_staged_orphan(
    now: SystemTime,
    modified: SystemTime,
    grace: Duration,
    margin: Duration,
    oldest_active_start: Option<SystemTime>,
) -> bool {
    if let Some(oldest) = oldest_active_start {
        match modified.checked_add(margin) {
            Some(protected) if protected >= oldest => return false,
            None => return false,
            Some(_) => {}
        }
    }
    let Ok(since) = now.duration_since(modified) else {
        return false;
    };
    let age = since.checked_sub(margin).unwrap_or(Duration::ZERO);
    age > grace
}

impl DurableLocalFileSystem {
    /// 遍历存储根下尚未发布的 `#<n>` 文件（不跟随符号链接）。
    pub fn list_unpublished_staging(&self) -> Result<Vec<(PathBuf, SystemTime)>> {
        check_linux_collect_supported()?;
        let candidates = list_candidates(self.root_dir(), self.root())?;
        Ok(candidates
            .into_iter()
            .map(|candidate| {
                (
                    join_parts(self.root(), &candidate.parts),
                    candidate.modified,
                )
            })
            .collect())
    }

    /// 按 §5.7 删除已超过宽限期、且不受在途事务保护的 `#<n>` 残留。
    ///
    /// 先完整列举；列举失败则本轮不删除任何文件，由调用方跳过本轮。
    /// 列举成功后再从打开时绑定的根目录句柄逐级进入并删除，删除前重新核验
    /// 类型与年龄。遍历与删除都不跟随符号链接。
    pub fn collect_unpublished_staging(
        &self,
        now: SystemTime,
        grace: Duration,
        margin: Duration,
        oldest_active_start: Option<SystemTime>,
    ) -> Result<StagedOrphanGcStats> {
        check_linux_collect_supported()?;
        let candidates = list_candidates(self.root_dir(), self.root())?;
        let mut stats = StagedOrphanGcStats {
            scanned: candidates.len(),
            ..StagedOrphanGcStats::default()
        };
        for candidate in candidates {
            match resolve_staging_file(self.root_dir(), self.root(), &candidate.parts, None) {
                Ok((dir, parent_path, name, modified)) => {
                    if should_collect_staged_orphan(
                        now,
                        modified,
                        grace,
                        margin,
                        oldest_active_start,
                    ) {
                        match unlink_in_dir(dir.as_ref(), &parent_path, &name) {
                            Ok(()) => stats.deleted += 1,
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                                stats.deleted += 1
                            }
                            Err(_) => stats.failed += 1,
                        }
                    } else {
                        stats.retained += 1;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => stats.retained += 1,
                Err(_) => stats.failed += 1,
            }
        }
        Ok(stats)
    }

    /// 按同一套 Q8 判定清理指定表前缀下的 `#<n>` 残留。
    ///
    /// 列举失败返回错误，调用方不得把前缀视为已清空。
    pub fn collect_unpublished_staging_under_prefix(
        &self,
        prefix: &str,
        now: SystemTime,
        grace: Duration,
        margin: Duration,
        oldest_active_start: Option<SystemTime>,
    ) -> Result<StagedOrphanGcStats> {
        check_linux_collect_supported()?;
        let candidates = list_candidates(self.root_dir(), self.root())?;
        let mut stats = StagedOrphanGcStats::default();
        for candidate in candidates {
            let path = join_parts(self.root(), &candidate.parts);
            if !staging_path_is_under_prefix(self.root(), &path, prefix) {
                continue;
            }
            stats.scanned += 1;
            match collect_one_parts(
                self.root_dir(),
                self.root(),
                &candidate.parts,
                now,
                grace,
                margin,
                oldest_active_start,
                None,
            ) {
                StagingOneResult::Deleted => stats.deleted += 1,
                StagingOneResult::Retained => stats.retained += 1,
                StagingOneResult::Failed | StagingOneResult::Replaced => stats.failed += 1,
            }
        }
        Ok(stats)
    }

    /// 对已列举出的一条 `#<n>` 路径按 Q8 判定尝试删除，删除前重新核验类型与年龄。
    pub fn collect_one_unpublished_staging(
        &self,
        path: &Path,
        now: SystemTime,
        grace: Duration,
        margin: Duration,
        oldest_active_start: Option<SystemTime>,
    ) -> Result<StagingOneResult> {
        self.collect_one_unpublished_staging_in(path, now, grace, margin, oldest_active_start, None)
    }

    pub(crate) fn collect_one_unpublished_staging_in(
        &self,
        path: &Path,
        now: SystemTime,
        grace: Duration,
        margin: Duration,
        oldest_active_start: Option<SystemTime>,
        expected_parents: Option<&HashMap<String, LocalDirIdentity>>,
    ) -> Result<StagingOneResult> {
        check_linux_collect_supported()?;
        let rel = path
            .strip_prefix(self.root())
            .map_err(|_| Error::internal("staging path is outside the store root"))?;
        let parts: Vec<std::ffi::OsString> = rel
            .components()
            .filter_map(|component| match component {
                std::path::Component::Normal(name) => Some(name.to_os_string()),
                _ => None,
            })
            .collect();
        Ok(collect_one_parts(
            self.root_dir(),
            self.root(),
            &parts,
            now,
            grace,
            margin,
            oldest_active_start,
            expected_parents,
        ))
    }
}

/// 单条暂存清理结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StagingOneResult {
    /// 已删除（含删除时已不存在）。
    Deleted,
    /// 因宽限期或在途事务保护而保留，或核验时已不存在。
    Retained,
    /// 核验或删除失败。
    Failed,
    /// 列举后父目录已被替换，不得删除新目录中的对象。
    Replaced,
}

pub(crate) fn staging_path_is_under_prefix(root: &Path, path: &Path, prefix: &str) -> bool {
    let Ok(rel) = path.strip_prefix(root) else {
        return false;
    };
    let prefix = Path::new(prefix.trim_start_matches('/').trim_end_matches('/'));
    if prefix.as_os_str().is_empty() {
        return false;
    }
    let prefix_parts: Vec<_> = prefix.components().collect();
    let rel_parts: Vec<_> = rel.components().collect();
    rel_parts.starts_with(&prefix_parts)
}

/// 从已绑定的存储根逐级不跟随符号链接地删除相对路径。
pub(crate) fn replaced_directory_error() -> std::io::Error {
    std::io::Error::other("directory was replaced after listing")
}

pub(crate) fn is_replaced_directory_error(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::Other
        && err
            .to_string()
            .contains("directory was replaced after listing")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LocalDirIdentity {
    dev: u64,
    ino: u64,
}

fn file_identity(file: &std::fs::File) -> Option<LocalDirIdentity> {
    let meta = file.metadata().ok()?;
    let (dev, ino) = crate::local::metadata_dev_ino(&meta)?;
    Some(LocalDirIdentity { dev, ino })
}

fn path_identity(path: &Path) -> Option<LocalDirIdentity> {
    let meta = std::fs::metadata(path).ok()?;
    let (dev, ino) = crate::local::metadata_dev_ino(&meta)?;
    Some(LocalDirIdentity { dev, ino })
}

fn dir_matches_current_path(dir: &std::fs::File, dir_path: &Path) -> bool {
    match (file_identity(dir), path_identity(dir_path)) {
        (Some(fd_id), Some(path_id)) => fd_id == path_id,
        _ => false,
    }
}

pub(crate) fn parent_identities_still_match(
    store: &DurableLocalFileSystem,
    expected: &HashMap<String, LocalDirIdentity>,
) -> bool {
    for (rel, want) in expected {
        match open_prefix_dir(store, &format!("{rel}/")) {
            Ok((dir, _, _)) if file_identity(&dir).as_ref() == Some(want) => {}
            _ => return false,
        }
    }
    true
}

pub(crate) fn capture_parent_identities(
    store: &DurableLocalFileSystem,
    object_paths: impl IntoIterator<Item = impl AsRef<str>>,
) -> Option<HashMap<String, LocalDirIdentity>> {
    if !local_dir_flags_supported() {
        return None;
    }
    let mut map = HashMap::new();
    for path in object_paths {
        let path = path.as_ref();
        let Some(parent) = Path::new(path).parent() else {
            continue;
        };
        let mut acc = String::new();
        for component in parent.components() {
            let std::path::Component::Normal(name) = component else {
                return None;
            };
            if !acc.is_empty() {
                acc.push('/');
            }
            acc.push_str(&name.to_string_lossy());
            if map.contains_key(&acc) {
                continue;
            }
            match open_prefix_dir(store, &format!("{acc}/")) {
                Ok((dir, _, _)) => {
                    let id = file_identity(&dir)?;
                    map.insert(acc.clone(), id);
                }
                Err(_) => return None,
            }
        }
    }
    Some(map)
}

pub(crate) fn capture_prefix_tree_identities(
    store: &DurableLocalFileSystem,
    prefix: &str,
) -> Option<HashMap<String, LocalDirIdentity>> {
    if !local_dir_flags_supported() {
        return None;
    }
    let parts = prefix_normal_parts(prefix)?;
    let mut map = HashMap::new();
    let mut dir = store.root_dir().map(|d| d.try_clone()).transpose().ok()?;
    if !handle_dir_reachable(dir.as_ref(), store.root()) {
        return None;
    }
    let mut path = store.root().to_path_buf();
    let mut rel = String::new();
    for part in &parts {
        let next = match open_child_dir(dir.as_ref(), &path, part) {
            Ok(next) => next,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Some(map);
            }
            Err(_) => return None,
        };
        let id = file_identity(&next)?;
        if !rel.is_empty() {
            rel.push('/');
        }
        rel.push_str(&part.to_string_lossy());
        map.insert(rel.clone(), id);
        path.push(part);
        dir = Some(next);
    }
    let dir = dir?;
    capture_subdir_identities(&dir, &path, &rel, &mut map)?;
    Some(map)
}

fn capture_subdir_identities(
    dir: &std::fs::File,
    dir_path: &Path,
    rel: &str,
    map: &mut HashMap<String, LocalDirIdentity>,
) -> Option<()> {
    let entries = read_dir_from_fd(Some(dir), dir_path).ok()?;
    for entry in entries {
        let Ok(entry) = entry else {
            return None;
        };
        let name = entry.file_name();
        if name == "." || name == ".." || name_is_unsafe(&name) {
            continue;
        }
        let Ok(child) = open_child_dir(Some(dir), dir_path, &name) else {
            continue;
        };
        let Ok(meta) = child.metadata() else {
            return None;
        };
        if !meta.is_dir() {
            continue;
        }
        let id = file_identity(&child)?;
        let child_rel = if rel.is_empty() {
            name.to_string_lossy().into_owned()
        } else {
            format!("{rel}/{}", name.to_string_lossy())
        };
        map.insert(child_rel.clone(), id);
        capture_subdir_identities(&child, &dir_path.join(&name), &child_rel, map)?;
    }
    Some(())
}

pub(crate) fn unlink_relative_nofollow(
    store: &DurableLocalFileSystem,
    relative: &str,
) -> std::io::Result<()> {
    unlink_relative_nofollow_in(store, relative, None)
}

pub(crate) fn unlink_relative_nofollow_in(
    store: &DurableLocalFileSystem,
    relative: &str,
    expected_parents: Option<&HashMap<String, LocalDirIdentity>>,
) -> std::io::Result<()> {
    if !local_dir_flags_supported() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "local nofollow delete is not supported on this platform",
        ));
    }
    let parts: Vec<std::ffi::OsString> = Path::new(relative)
        .components()
        .map(|component| match component {
            std::path::Component::Normal(name) => Ok(name.to_os_string()),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "object path is not relative",
            )),
        })
        .collect::<std::io::Result<_>>()?;
    let Some((name, dirs)) = parts.split_last() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty object path",
        ));
    };
    let mut dir = store.root_dir().map(|d| d.try_clone()).transpose()?;
    let mut path = store.root().to_path_buf();
    let mut rel = String::new();
    for part in dirs {
        let next = open_child_dir(dir.as_ref(), &path, part)?;
        if !rel.is_empty() {
            rel.push('/');
        }
        rel.push_str(&part.to_string_lossy());
        if let Some(expected) = expected_parents {
            let Some(actual) = file_identity(&next) else {
                return Err(std::io::Error::other("directory identity is unavailable"));
            };
            if expected.get(&rel) != Some(&actual) {
                return Err(replaced_directory_error());
            }
        }
        path.push(part);
        dir = Some(next);
    }
    unlink_in_dir(dir.as_ref(), &path, name)
}

/// 本地前缀在不跟随符号链接的逐级打开下的状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalPrefixState {
    Ready,
    Missing,
    Blocked,
}

fn prefix_normal_parts(prefix: &str) -> Option<Vec<std::ffi::OsString>> {
    let prefix = Path::new(prefix.trim_start_matches('/').trim_end_matches('/'));
    if prefix.as_os_str().is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    for component in prefix.components() {
        let std::path::Component::Normal(name) = component else {
            return None;
        };
        if name_is_unsafe(name) {
            return None;
        }
        parts.push(name.to_os_string());
    }
    if parts.is_empty() { None } else { Some(parts) }
}

fn open_prefix_dir(
    store: &DurableLocalFileSystem,
    prefix: &str,
) -> Result<(std::fs::File, PathBuf, Vec<std::ffi::OsString>), LocalPrefixState> {
    let Some(parts) = prefix_normal_parts(prefix) else {
        return Err(LocalPrefixState::Blocked);
    };
    let mut dir = store
        .root_dir()
        .map(|d| d.try_clone())
        .transpose()
        .map_err(|_| LocalPrefixState::Blocked)?;
    if !handle_dir_reachable(dir.as_ref(), store.root()) {
        return Err(LocalPrefixState::Blocked);
    }
    let mut path = store.root().to_path_buf();
    for part in &parts {
        if !handle_dir_reachable(dir.as_ref(), &path) {
            return Err(LocalPrefixState::Blocked);
        }
        match open_child_dir(dir.as_ref(), &path, part) {
            Ok(next) => {
                path.push(part);
                dir = Some(next);
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !handle_dir_reachable(dir.as_ref(), &path) {
                    return Err(LocalPrefixState::Blocked);
                }
                return Err(LocalPrefixState::Missing);
            }
            Err(_) => return Err(LocalPrefixState::Blocked),
        }
    }
    let Some(dir) = dir else {
        return Err(LocalPrefixState::Blocked);
    };
    Ok((dir, path, parts))
}

pub(crate) fn inspect_local_prefix(
    store: &DurableLocalFileSystem,
    prefix: &str,
) -> LocalPrefixState {
    if !local_dir_flags_supported() {
        return inspect_prefix_existence_only(store, prefix);
    }
    match open_prefix_dir(store, prefix) {
        Ok(_) => LocalPrefixState::Ready,
        Err(state) => state,
    }
}

/// 无法锚定句柄时，只确认前缀是否已不存在；存在则视为不可安全清扫。
fn metadata_is_plain_dir(meta: &std::fs::Metadata) -> bool {
    let plain = meta.file_type().is_dir() && !meta.file_type().is_symlink();
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        return plain && meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0;
    }
    plain
}

fn inspect_prefix_existence_only(store: &DurableLocalFileSystem, prefix: &str) -> LocalPrefixState {
    let Some(parts) = prefix_normal_parts(prefix) else {
        return LocalPrefixState::Blocked;
    };
    let mut path = store.root().to_path_buf();
    for part in &parts {
        path.push(part);
        match std::fs::symlink_metadata(&path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return LocalPrefixState::Missing;
            }
            Ok(meta) if metadata_is_plain_dir(&meta) => {}
            Ok(_) | Err(_) => return LocalPrefixState::Blocked,
        }
    }
    LocalPrefixState::Blocked
}

pub(crate) fn prepare_local_prefix(
    store: &DurableLocalFileSystem,
    prefix: &str,
    should_stop: impl Fn() -> bool,
) -> LocalPrefixState {
    if should_stop() {
        return LocalPrefixState::Blocked;
    }
    // 只确认前缀分量可安全打开，不在分组删除前解除链接，以免破坏反向引用顺序。
    inspect_local_prefix(store, prefix)
}

/// 本地前缀在空目录回收后的完成状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalPrefixCleanup {
    Missing,
    Clean,
    Residual,
    Blocked,
}

pub(crate) fn prefix_matches_recorded_identity(
    store: &DurableLocalFileSystem,
    prefix: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
) -> bool {
    let Some(expected) = expected else {
        return true;
    };
    let key = prefix.trim_start_matches('/').trim_end_matches('/');
    match open_prefix_dir(store, prefix) {
        Ok((dir, _, _)) => file_identity(&dir).as_ref() == expected.get(key),
        Err(LocalPrefixState::Missing) => true,
        Err(_) => false,
    }
}

fn dir_matches_recorded(
    dir: &std::fs::File,
    rel: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
) -> bool {
    let Some(expected) = expected else {
        return true;
    };
    match file_identity(dir) {
        Some(actual) => expected.get(rel) == Some(&actual),
        None => false,
    }
}

fn child_rel_key(parent_rel: &str, name: &std::ffi::OsStr) -> String {
    if parent_rel.is_empty() {
        name.to_string_lossy().into_owned()
    } else {
        format!("{parent_rel}/{}", name.to_string_lossy())
    }
}

/// 仅在当前路径上的目录身份与列举前记录一致时删除空目录。
fn rmdir_recorded_empty_dir(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
    rel: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
) -> Result<bool, ()> {
    match open_child_dir(parent, parent_path, name) {
        Ok(current) => {
            if !dir_matches_recorded(&current, rel, expected) {
                return Err(());
            }
            match rmdir_in_dir(parent, parent_path, name) {
                Ok(()) => Ok(true),
                Err(_) => Ok(false),
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(_) => Err(()),
    }
}

pub(crate) fn finalize_local_prefix(
    store: &DurableLocalFileSystem,
    prefix: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
    before_remove_empty_dirs: Option<fn()>,
    after_remove_empty_dirs: Option<fn()>,
    after_open_prefix_for_residual: Option<fn()>,
) -> LocalPrefixCleanup {
    if !store.root_binding_matches_path() {
        return LocalPrefixCleanup::Blocked;
    }
    if !prefix_matches_recorded_identity(store, prefix, expected) {
        return LocalPrefixCleanup::Blocked;
    }
    match inspect_local_prefix(store, prefix) {
        LocalPrefixState::Missing => finalize_missing(store, prefix),
        LocalPrefixState::Blocked => LocalPrefixCleanup::Blocked,
        LocalPrefixState::Ready => {
            match prefix_has_residual(store, prefix, expected, after_open_prefix_for_residual) {
                Ok(true) => LocalPrefixCleanup::Residual,
                Err(_) => LocalPrefixCleanup::Blocked,
                Ok(false) => {
                    if !prefix_matches_recorded_identity(store, prefix, expected) {
                        return LocalPrefixCleanup::Blocked;
                    }
                    if let Some(hook) = before_remove_empty_dirs {
                        hook();
                    }
                    let prefix_gone = match remove_empty_dirs(store, prefix, expected) {
                        Ok(gone) => gone,
                        Err(()) => return LocalPrefixCleanup::Blocked,
                    };
                    if let Some(hook) = after_remove_empty_dirs {
                        hook();
                    }
                    match inspect_local_prefix(store, prefix) {
                        LocalPrefixState::Missing => finalize_missing(store, prefix),
                        LocalPrefixState::Blocked => LocalPrefixCleanup::Blocked,
                        LocalPrefixState::Ready => {
                            // 已记录前缀被移走后，同一路径再出现的目录即使 dev/ino
                            // 碰巧复用，也不得当成原来的空前缀。
                            if prefix_gone
                                || !prefix_matches_recorded_identity(store, prefix, expected)
                            {
                                return LocalPrefixCleanup::Blocked;
                            }
                            match prefix_has_residual(
                                store,
                                prefix,
                                expected,
                                after_open_prefix_for_residual,
                            ) {
                                Ok(false) => LocalPrefixCleanup::Clean,
                                Ok(true) => LocalPrefixCleanup::Residual,
                                Err(_) => LocalPrefixCleanup::Blocked,
                            }
                        }
                    }
                }
            }
        }
    }
}

pub(crate) fn finalize_missing(store: &DurableLocalFileSystem, prefix: &str) -> LocalPrefixCleanup {
    // 句柄侧已看不到前缀，但当前路径又出现新目录时，不得视为已清空。
    // 无清扫能力的平台没有可用根句柄，只按路径存在性确认。
    let path_missing = inspect_prefix_existence_only(store, prefix) == LocalPrefixState::Missing;
    if local_dir_flags_supported() {
        if !store.root_binding_matches_path() || !path_missing {
            LocalPrefixCleanup::Blocked
        } else {
            LocalPrefixCleanup::Missing
        }
    } else if path_missing {
        LocalPrefixCleanup::Missing
    } else {
        LocalPrefixCleanup::Blocked
    }
}

fn prefix_has_residual(
    store: &DurableLocalFileSystem,
    prefix: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
    after_open_prefix_for_residual: Option<fn()>,
) -> Result<bool, ()> {
    match open_prefix_dir(store, prefix) {
        Ok((dir, path, _)) => {
            if let Some(hook) = after_open_prefix_for_residual {
                hook();
            }
            if !dir_matches_current_path(&dir, &path) {
                return Err(());
            }
            let key = prefix.trim_start_matches('/').trim_end_matches('/');
            if !dir_matches_recorded(&dir, key, expected) {
                return Err(());
            }
            let residual = dir_has_residual(&dir, &path, key, expected)?;
            if !dir_matches_current_path(&dir, &path) {
                return Err(());
            }
            if !dir_matches_recorded(&dir, key, expected) {
                return Err(());
            }
            Ok(residual)
        }
        Err(LocalPrefixState::Missing) => {
            if finalize_missing(store, prefix) == LocalPrefixCleanup::Missing {
                Ok(false)
            } else {
                Err(())
            }
        }
        Err(_) => Err(()),
    }
}

fn dir_has_residual(
    dir: &std::fs::File,
    dir_path: &Path,
    rel: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
) -> Result<bool, ()> {
    let entries = read_dir_from_fd(Some(dir), dir_path).map_err(|_| ())?;
    for entry in entries {
        let entry = entry.map_err(|_| ())?;
        let name = entry.file_name();
        if name_is_unsafe(&name) {
            return Ok(true);
        }
        let child_path = dir_path.join(&name);
        let child_rel = child_rel_key(rel, &name);
        match open_child_dir(Some(dir), dir_path, &name) {
            Ok(child) => {
                if !dir_matches_recorded(&child, &child_rel, expected) {
                    return Err(());
                }
                if dir_has_residual(&child, &child_path, &child_rel, expected)? {
                    return Ok(true);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !handle_dir_reachable(Some(dir), dir_path) {
                    return Err(());
                }
            }
            Err(_) => return Ok(true),
        }
    }
    Ok(false)
}

fn remove_empty_dirs(
    store: &DurableLocalFileSystem,
    prefix: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
) -> Result<bool, ()> {
    match inspect_local_prefix(store, prefix) {
        LocalPrefixState::Ready => {}
        LocalPrefixState::Missing => return Ok(true),
        LocalPrefixState::Blocked => return Err(()),
    }
    let Some(parts) = prefix_normal_parts(prefix) else {
        return Ok(false);
    };
    let mut dir = store
        .root_dir()
        .map(|d| d.try_clone())
        .transpose()
        .map_err(|_| ())?;
    let mut path = store.root().to_path_buf();
    let mut rel = String::new();
    let mut stack: Vec<(Option<std::fs::File>, PathBuf, std::ffi::OsString, String)> = Vec::new();
    for part in &parts {
        let next = match open_child_dir(dir.as_ref(), &path, part) {
            Ok(next) => next,
            // 已记录前缀已不在原路径，调用方若再看到该路径应视为替换。
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(_) => return Err(()),
        };
        let next_rel = child_rel_key(&rel, part);
        if !dir_matches_recorded(&next, &next_rel, expected) {
            return Err(());
        }
        stack.push((dir, path.clone(), part.clone(), next_rel.clone()));
        path.push(part);
        rel = next_rel;
        dir = Some(next);
    }
    let mut prefix_gone = false;
    if let Some(leaf) = dir.as_ref() {
        match remove_empty_in(leaf, &path, &rel, expected) {
            Ok(true) => {
                if let Some((parent, parent_path, name, child_rel)) = stack.pop() {
                    prefix_gone = rmdir_recorded_empty_dir(
                        parent.as_ref(),
                        &parent_path,
                        &name,
                        &child_rel,
                        expected,
                    )?;
                    if !prefix_gone {
                        return Ok(false);
                    }
                }
            }
            Ok(false) => return Ok(false),
            Err(()) => return Err(()),
        }
    }
    // 自底向上尽力删除已空的祖先，不越过存储根。
    while let Some((parent, parent_path, name, child_rel)) = stack.pop() {
        match open_child_dir(parent.as_ref(), &parent_path, &name) {
            Ok(current) => {
                if !dir_matches_recorded(&current, &child_rel, expected) {
                    return Err(());
                }
                if !dir_is_empty(&current, &parent_path.join(&name)) {
                    break;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) => return Err(()),
        }
        if !rmdir_recorded_empty_dir(parent.as_ref(), &parent_path, &name, &child_rel, expected)? {
            break;
        }
    }
    Ok(prefix_gone)
}

fn remove_empty_in(
    dir: &std::fs::File,
    dir_path: &Path,
    rel: &str,
    expected: Option<&HashMap<String, LocalDirIdentity>>,
) -> Result<bool, ()> {
    if !dir_matches_recorded(dir, rel, expected) {
        return Err(());
    }
    let Ok(entries) = read_dir_from_fd(Some(dir), dir_path) else {
        return Err(());
    };
    let mut empty = true;
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name_is_unsafe(&name) {
            empty = false;
            continue;
        }
        let child_path = dir_path.join(&name);
        let child_rel = child_rel_key(rel, &name);
        match open_child_dir(Some(dir), dir_path, &name) {
            Ok(child) => {
                if !dir_matches_recorded(&child, &child_rel, expected) {
                    return Err(());
                }
                match remove_empty_in(&child, &child_path, &child_rel, expected) {
                    Ok(true) => {
                        if !rmdir_recorded_empty_dir(
                            Some(dir),
                            dir_path,
                            &name,
                            &child_rel,
                            expected,
                        )? {
                            empty = false;
                        }
                    }
                    Ok(false) => empty = false,
                    Err(()) => return Err(()),
                }
            }
            Err(err) if is_loop_or_symlink_err(&err) => {
                empty = false;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => empty = false,
        }
    }
    Ok(empty)
}

fn dir_is_empty(dir: &std::fs::File, dir_path: &Path) -> bool {
    match read_dir_from_fd(Some(dir), dir_path) {
        Ok(entries) => entries.flatten().next().is_none(),
        Err(_) => false,
    }
}

#[cfg(windows)]
fn is_reparse_or_symlink(meta: &std::fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    meta.file_type().is_symlink() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

fn is_loop_or_symlink_err(err: &std::io::Error) -> bool {
    // Linux ELOOP = 40，macOS ELOOP = 62。不引用仍不稳定的 ErrorKind。
    matches!(err.raw_os_error(), Some(40) | Some(62))
}

#[allow(clippy::too_many_arguments)]
fn collect_one_parts(
    root_dir: Option<&std::fs::File>,
    root_path: &Path,
    parts: &[std::ffi::OsString],
    now: SystemTime,
    grace: Duration,
    margin: Duration,
    oldest_active_start: Option<SystemTime>,
    expected_parents: Option<&HashMap<String, LocalDirIdentity>>,
) -> StagingOneResult {
    match resolve_staging_file(root_dir, root_path, parts, expected_parents) {
        Ok((dir, parent_path, name, modified)) => {
            if should_collect_staged_orphan(now, modified, grace, margin, oldest_active_start) {
                match unlink_in_dir(dir.as_ref(), &parent_path, &name) {
                    Ok(()) => StagingOneResult::Deleted,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        StagingOneResult::Deleted
                    }
                    Err(_) => StagingOneResult::Failed,
                }
            } else {
                StagingOneResult::Retained
            }
        }
        Err(err) if is_replaced_directory_error(&err) => StagingOneResult::Replaced,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => StagingOneResult::Retained,
        Err(_) => StagingOneResult::Failed,
    }
}

struct StagingCandidate {
    parts: Vec<std::ffi::OsString>,
    modified: SystemTime,
}

fn join_parts(root: &Path, parts: &[std::ffi::OsString]) -> PathBuf {
    let mut path = root.to_path_buf();
    for part in parts {
        path.push(part);
    }
    path
}

fn check_linux_collect_supported() -> Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if !linux_dir_open_flags_verified() {
        return Err(Error::internal(
            "staged orphan gc open flags are not verified on this architecture",
        ));
    }
    Ok(())
}

pub(crate) fn local_dir_flags_supported() -> bool {
    // Linux / Android：仅在已核验的 O_NOFOLLOW / O_DIRECTORY 标志下，才用
    // `/proc/self/fd` 把列举和删除锚定到已打开的父目录句柄。
    // macOS：沿用 Q8 的 O_NOFOLLOW 路径打开（本 crate 禁止 unsafe，无法做 *at）。
    // 其它平台（含 Windows）：列举 / 删除仍可能按完整路径重新解析，无法锚定
    // 父目录句柄；为避免跟随被替换的目录或目录联接点，S4 本地清扫跳过并保留墓碑。
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        check_linux_collect_supported().is_ok()
    }
    #[cfg(target_os = "macos")]
    {
        true
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        false
    }
}

fn list_candidates(
    root_dir: Option<&std::fs::File>,
    root_path: &Path,
) -> Result<Vec<StagingCandidate>> {
    let mut out = Vec::new();
    let mut prefix = Vec::new();
    list_dir(root_dir, root_path, &mut prefix, &mut out)?;
    Ok(out)
}

fn list_dir(
    dir: Option<&std::fs::File>,
    dir_path: &Path,
    prefix: &mut Vec<std::ffi::OsString>,
    out: &mut Vec<StagingCandidate>,
) -> Result<()> {
    let entries = read_dir_handle(dir, dir_path)?;
    for entry in entries {
        let entry = entry.map_err(|err| {
            Error::internal(format!(
                "read staging directory {}: {err}",
                dir_path.display()
            ))
        })?;
        let name = entry.file_name();
        if name == "." || name == ".." || name_is_unsafe(&name) {
            continue;
        }
        let file_type = entry.file_type().map_err(|err| {
            Error::internal(format!(
                "stat staging directory entry {}/{}: {err}",
                dir_path.display(),
                Path::new(&name).display()
            ))
        })?;
        if file_type.is_symlink() {
            continue;
        }
        let child_path = dir_path.join(&name);
        if file_type.is_dir() {
            // 有根句柄时继续句柄相对进入。无法打开目录句柄的平台（如 Windows）
            // 按路径递归，避免普通 File::open 打开目录失败导致整轮跳过。
            let child = match open_child_dir(dir, dir_path, &name) {
                Ok(child) => Some(child),
                Err(_) if dir.is_none() => None,
                Err(err) => {
                    return Err(Error::internal(format!(
                        "open staging directory {}: {err}",
                        child_path.display()
                    )));
                }
            };
            prefix.push(name);
            list_dir(child.as_ref(), &child_path, prefix, out)?;
            prefix.pop();
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !is_unpublished_staging_name(name_str) {
            continue;
        }
        let modified = open_regular_file(dir, dir_path, &name).map_err(|err| {
            Error::internal(format!("stat staging file {}: {err}", child_path.display()))
        })?;
        prefix.push(name);
        out.push(StagingCandidate {
            parts: prefix.clone(),
            modified,
        });
        prefix.pop();
    }
    Ok(())
}

fn resolve_staging_file(
    root_dir: Option<&std::fs::File>,
    root_path: &Path,
    parts: &[std::ffi::OsString],
    expected_parents: Option<&HashMap<String, LocalDirIdentity>>,
) -> std::io::Result<(
    Option<std::fs::File>,
    PathBuf,
    std::ffi::OsString,
    SystemTime,
)> {
    let Some((name, dirs)) = parts.split_last() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty staging path",
        ));
    };
    if let Some(root_dir) = root_dir {
        let mut dir = root_dir.try_clone()?;
        let mut path = root_path.to_path_buf();
        let mut rel = String::new();
        for part in dirs {
            dir = open_child_dir(Some(&dir), &path, part)?;
            if !rel.is_empty() {
                rel.push('/');
            }
            rel.push_str(&part.to_string_lossy());
            if let Some(expected) = expected_parents {
                let Some(actual) = file_identity(&dir) else {
                    return Err(replaced_directory_error());
                };
                if expected.get(&rel) != Some(&actual) {
                    return Err(replaced_directory_error());
                }
            }
            path.push(part);
        }
        let modified = open_regular_file(Some(&dir), &path, name)?;
        return Ok((Some(dir), path, name.clone(), modified));
    }
    let mut path = root_path.to_path_buf();
    for part in dirs {
        path.push(part);
    }
    let modified = open_regular_file(None, &path, name)?;
    Ok((None, path, name.clone(), modified))
}

fn open_regular_file(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
) -> std::io::Result<SystemTime> {
    let file = open_child_file(parent, parent_path, name)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(std::io::Error::other("staging path is not a regular file"));
    }
    meta.modified()
}

fn name_is_unsafe(name: &std::ffi::OsStr) -> bool {
    let bytes = name.as_encoded_bytes();
    bytes.is_empty() || bytes.contains(&b'/') || bytes.contains(&0)
}

fn read_dir_handle(dir: Option<&std::fs::File>, dir_path: &Path) -> Result<fs::ReadDir> {
    read_dir_from_fd(dir, dir_path).map_err(|err| {
        Error::internal(format!(
            "read staging directory {}: {err}",
            dir_path.display()
        ))
    })
}

fn read_dir_from_fd(dir: Option<&std::fs::File>, dir_path: &Path) -> std::io::Result<fs::ReadDir> {
    fs::read_dir(dir_list_path(dir, dir_path))
}

fn handle_dir_reachable(dir: Option<&std::fs::File>, dir_path: &Path) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let Some(dir) = dir else {
            return false;
        };
        use std::os::fd::AsRawFd;
        let proc = std::path::PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        if !std::fs::metadata(&proc).is_ok_and(|meta| meta.is_dir()) {
            return false;
        }
        dir_matches_current_path(dir, dir_path)
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        let Some(dir) = dir else {
            return dir_path.is_dir();
        };
        match (file_identity(dir), path_identity(dir_path)) {
            (Some(fd_id), Some(path_id)) => fd_id == path_id,
            _ => false,
        }
    }
}

fn dir_list_path(dir: Option<&std::fs::File>, dir_path: &Path) -> PathBuf {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        if let Some(dir) = dir {
            use std::os::fd::AsRawFd;
            return PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        }
        dir_path.to_path_buf()
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        let _ = dir;
        dir_path.to_path_buf()
    }
}

fn open_child_dir(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
) -> std::io::Result<std::fs::File> {
    open_child(parent, parent_path, name, true)
}

fn open_child_file(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
) -> std::io::Result<std::fs::File> {
    open_child(parent, parent_path, name, false)
}

fn unlink_in_dir(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
) -> std::io::Result<()> {
    fs::remove_file(child_probe_path(parent, parent_path, name)?)
}

fn rmdir_in_dir(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
) -> std::io::Result<()> {
    fs::remove_dir(child_probe_path(parent, parent_path, name)?)
}

fn child_probe_path(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
) -> std::io::Result<PathBuf> {
    if name_is_unsafe(name) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "staging name is not a single path component",
        ));
    }
    Ok(dir_list_path(parent, parent_path).join(name))
}

fn open_child(
    parent: Option<&std::fs::File>,
    parent_path: &Path,
    name: &std::ffi::OsStr,
    directory: bool,
) -> std::io::Result<std::fs::File> {
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true);
        opts.custom_flags(if directory {
            open_o_directory() | open_o_nofollow() | open_o_cloexec()
        } else {
            open_o_nofollow() | open_o_cloexec() | open_o_nonblock()
        });
        opts.open(child_probe_path(parent, parent_path, name)?)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        let _ = parent;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        let mut flags = FILE_FLAG_OPEN_REPARSE_POINT;
        if directory {
            flags |= FILE_FLAG_BACKUP_SEMANTICS;
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(flags)
            .open(child_probe_path(parent, parent_path, name)?)?;
        let meta = file.metadata()?;
        if is_reparse_or_symlink(&meta) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "path is a reparse point",
            ));
        }
        if directory && !meta.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "path is not a directory",
            ));
        }
        Ok(file)
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    )))]
    {
        let _ = (parent, directory);
        std::fs::OpenOptions::new()
            .read(true)
            .open(parent_path.join(name))
    }
}

// Linux O_DIRECTORY / O_NOFOLLOW 按已核验的 UAPI 分组，不能把「非 x86」一律
// 当成 asm-generic。x86 族、s390x、riscv、loongarch64 等与 asm-generic 同为
// 0o200000 / 0o400000；aarch64、arm、powerpc、m68k 在架构头里覆盖为
// 0o40000 / 0o100000。O_CLOEXEC / O_NONBLOCK 在这些架构上均为 0o2000000 /
// 0o4000。mips、sparc 等的 NONBLOCK/CLOEXEC 不同，视为未核验，本轮跳过收集。
#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    any(
        target_arch = "x86_64",
        target_arch = "x86",
        target_arch = "s390x",
        target_arch = "riscv32",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "csky",
        target_arch = "hexagon"
    )
))]
fn linux_dir_open_flags_verified() -> bool {
    true
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    any(
        target_arch = "x86_64",
        target_arch = "x86",
        target_arch = "s390x",
        target_arch = "riscv32",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "csky",
        target_arch = "hexagon"
    )
))]
fn open_o_directory() -> i32 {
    0o200000
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    any(
        target_arch = "x86_64",
        target_arch = "x86",
        target_arch = "s390x",
        target_arch = "riscv32",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "csky",
        target_arch = "hexagon"
    )
))]
fn open_o_nofollow() -> i32 {
    0o400000
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    any(
        target_arch = "aarch64",
        target_arch = "arm",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "m68k"
    )
))]
fn linux_dir_open_flags_verified() -> bool {
    true
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    any(
        target_arch = "aarch64",
        target_arch = "arm",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "m68k"
    )
))]
fn open_o_directory() -> i32 {
    0o40000
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    any(
        target_arch = "aarch64",
        target_arch = "arm",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "m68k"
    )
))]
fn open_o_nofollow() -> i32 {
    0o100000
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    not(any(
        target_arch = "x86_64",
        target_arch = "x86",
        target_arch = "s390x",
        target_arch = "riscv32",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "csky",
        target_arch = "hexagon",
        target_arch = "aarch64",
        target_arch = "arm",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "m68k"
    ))
))]
fn linux_dir_open_flags_verified() -> bool {
    false
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    not(any(
        target_arch = "x86_64",
        target_arch = "x86",
        target_arch = "s390x",
        target_arch = "riscv32",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "csky",
        target_arch = "hexagon",
        target_arch = "aarch64",
        target_arch = "arm",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "m68k"
    ))
))]
fn open_o_directory() -> i32 {
    0
}

#[cfg(all(
    any(target_os = "linux", target_os = "android"),
    not(any(
        target_arch = "x86_64",
        target_arch = "x86",
        target_arch = "s390x",
        target_arch = "riscv32",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "csky",
        target_arch = "hexagon",
        target_arch = "aarch64",
        target_arch = "arm",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "m68k"
    ))
))]
fn open_o_nofollow() -> i32 {
    0
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn open_o_cloexec() -> i32 {
    0o2000000
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn open_o_nonblock() -> i32 {
    0o4000
}

#[cfg(target_os = "macos")]
fn open_o_directory() -> i32 {
    0x0010_0000
}

#[cfg(target_os = "macos")]
fn open_o_nofollow() -> i32 {
    0x0000_0100
}

#[cfg(target_os = "macos")]
fn open_o_cloexec() -> i32 {
    0x0100_0000
}

#[cfg(target_os = "macos")]
fn open_o_nonblock() -> i32 {
    0x0000_0004
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, File};
    use std::io::Write;
    use std::time::{Duration, SystemTime};

    fn temp_root(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("ferrolap-q8-{tag}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn write_file(path: &Path, mtime: SystemTime) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut file = File::create(path).unwrap();
        file.write_all(b"staging").unwrap();
        file.sync_all().unwrap();
        file.set_modified(mtime).unwrap();
    }

    struct TempRoot(PathBuf);

    impl Drop for TempRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn setup(tag: &str) -> (TempRoot, DurableLocalFileSystem, PathBuf) {
        let tmp = TempRoot(temp_root(tag));
        let store = DurableLocalFileSystem::open(&tmp.0).unwrap();
        let root = store.root().to_path_buf();
        (tmp, store, root)
    }

    fn ts(now: SystemTime, ago: Duration) -> SystemTime {
        now.checked_sub(ago).unwrap()
    }

    #[test]
    fn staging_path_under_prefix_uses_native_components() {
        let root = Path::new("/data");
        assert!(staging_path_is_under_prefix(
            root,
            Path::new("/data/db_1/tbl_2/data.parquet#41"),
            "db_1/tbl_2/",
        ));
        let escaped = root.join("db_1\\tbl_2").join("part.parquet#41");
        #[cfg(windows)]
        assert!(
            staging_path_is_under_prefix(root, &escaped, "db_1/tbl_2/"),
            "Windows 上将反斜杠视为分隔符，应按原生分量匹配前缀"
        );
        #[cfg(not(windows))]
        assert!(
            !staging_path_is_under_prefix(root, &escaped, "db_1/tbl_2/"),
            "非 Windows 上名为 db_1\\tbl_2 的同级目录不得被当成 db_1/tbl_2"
        );
    }

    #[cfg(unix)]
    #[test]
    fn unlink_relative_nofollow_does_not_follow_replaced_parent() {
        let (_tmp, store, root) = setup("unlink-nofollow");
        let table = root.join("db_1").join("tbl_2").join("data");
        fs::create_dir_all(&table).unwrap();
        fs::write(table.join("inside.bin"), b"inside").unwrap();
        let outside = root.join("outside-target").join("data");
        fs::create_dir_all(&outside).unwrap();
        let victim = outside.join("inside.bin");
        fs::write(&victim, b"victim").unwrap();
        let tbl = root.join("db_1").join("tbl_2");
        fs::remove_dir_all(&tbl).unwrap();
        std::os::unix::fs::symlink(outside.parent().unwrap(), &tbl).unwrap();
        let err = unlink_relative_nofollow(&store, "db_1/tbl_2/data/inside.bin").unwrap_err();
        assert!(victim.is_file(), "不跟随链接的删除不得改动链接目标: {err}");
    }

    #[test]
    fn staging_name_matches_object_store_rule() {
        assert!(is_unpublished_staging_name("data.parquet#1"));
        assert!(is_unpublished_staging_name("data.parquet#0"));
        assert!(is_unpublished_staging_name("foo#42"));
        assert!(!is_unpublished_staging_name("data.parquet"));
        assert!(!is_unpublished_staging_name("data.parquet#"));
        assert!(!is_unpublished_staging_name("data.parquet#1a"));
        assert!(!is_unpublished_staging_name("foo#1#2"));
        assert!(!is_unpublished_staging_name("#"));
        assert!(!is_unpublished_staging_name("#1"));
        assert!(!is_unpublished_staging_name("#42"));
    }

    #[test]
    fn past_grace_without_active_txn_is_collected() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        assert!(should_collect_staged_orphan(
            now,
            ts(now, Duration::from_secs(120)),
            grace,
            margin,
            None,
        ));
    }

    #[test]
    fn within_grace_is_retained() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        assert!(!should_collect_staged_orphan(
            now,
            ts(now, Duration::from_secs(50)),
            grace,
            margin,
            None,
        ));
    }

    #[test]
    fn past_grace_but_protected_by_active_txn_is_retained() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(30);
        let oldest = now.checked_sub(Duration::from_secs(90)).unwrap();
        let modified = now.checked_sub(Duration::from_secs(100)).unwrap();
        // age = 100s - 30s = 70s > 60s，已过宽限期；
        // modified + margin = now - 70s >= oldest (now - 90s)，受在途事务保护。
        assert!(!should_collect_staged_orphan(
            now,
            modified,
            grace,
            margin,
            Some(oldest),
        ));
    }

    #[test]
    fn past_grace_and_older_than_active_txn_is_collected() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let oldest = now.checked_sub(Duration::from_secs(90)).unwrap();
        let modified = now.checked_sub(Duration::from_secs(200)).unwrap();
        assert!(should_collect_staged_orphan(
            now,
            modified,
            grace,
            margin,
            Some(oldest),
        ));
    }

    #[test]
    fn age_equal_to_grace_is_retained() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        // age = 70s - 10s = 60s，未超过宽限期。
        assert!(!should_collect_staged_orphan(
            now,
            ts(now, Duration::from_secs(70)),
            grace,
            margin,
            None,
        ));
    }

    #[test]
    fn collect_deletes_expired_staging_and_keeps_the_rest() {
        let (_tmp, store, root) = setup("collect");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let oldest = now.checked_sub(Duration::from_secs(90)).unwrap();

        let expired = root.join("db_1/tbl_1/data.parquet#1");
        let protected = root.join("db_1/tbl_1/data.parquet#2");
        let fresh = root.join("db_1/tbl_1/data.parquet#3");
        let published = root.join("db_1/tbl_1/data.parquet");
        write_file(&expired, ts(now, Duration::from_secs(200)));
        write_file(&protected, ts(now, Duration::from_secs(100)));
        write_file(&fresh, ts(now, Duration::from_secs(20)));
        write_file(&published, ts(now, Duration::from_secs(200)));

        let stats = store
            .collect_unpublished_staging(now, grace, margin, Some(oldest))
            .unwrap();
        assert_eq!(stats.scanned, 3);
        assert_eq!(stats.deleted, 1);
        assert_eq!(stats.retained, 2);
        assert_eq!(stats.failed, 0);
        assert!(!expired.exists());
        assert!(protected.exists());
        assert!(fresh.exists());
        assert!(published.exists());
    }

    #[test]
    fn collect_without_active_txn_only_applies_grace() {
        let (_tmp, store, root) = setup("no-txn");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let expired = root.join("part-0.parquet#7");
        let fresh = root.join("part-1.parquet#8");
        write_file(&expired, ts(now, Duration::from_secs(200)));
        write_file(&fresh, ts(now, Duration::from_secs(20)));

        let stats = store
            .collect_unpublished_staging(now, grace, margin, None)
            .unwrap();
        assert_eq!(stats.deleted, 1);
        assert_eq!(stats.retained, 1);
        assert!(!expired.exists());
        assert!(fresh.exists());
    }

    #[test]
    fn bare_hash_digit_name_is_not_collected() {
        let (_tmp, store, root) = setup("bare-hash");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let bare = root.join("#1");
        write_file(&bare, ts(now, Duration::from_secs(200)));
        let stats = store
            .collect_unpublished_staging(now, grace, margin, None)
            .unwrap();
        assert_eq!(stats.scanned, 0);
        assert_eq!(stats.deleted, 0);
        assert!(bare.exists(), "根下的 #1 不是上传暂存，即使过期也不应删除");
    }

    #[cfg(unix)]
    #[test]
    fn symlink_dir_outside_root_is_not_followed() {
        let (_tmp, store, root) = setup("symlink-dir");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let outside = root.parent().unwrap().join(format!(
            "ferrolap-q8-outside-{}-{}",
            std::process::id(),
            now.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&outside).unwrap();
        let escaped = outside.join("data.parquet#1");
        write_file(&escaped, ts(now, Duration::from_secs(200)));
        std::os::unix::fs::symlink(&outside, root.join("outside_link")).unwrap();
        let leaked = root.join("db_1/part.parquet#9");
        write_file(&leaked, ts(now, Duration::from_secs(200)));

        let stats = store
            .collect_unpublished_staging(now, grace, margin, None)
            .unwrap();
        assert_eq!(stats.deleted, 1);
        assert!(!leaked.exists());
        assert!(
            escaped.exists(),
            "不得跟随指向存储根外的符号链接并删除外部文件"
        );
        let _ = fs::remove_dir_all(&outside);
    }

    #[cfg(unix)]
    #[test]
    fn symlink_file_outside_root_is_not_deleted() {
        let (_tmp, store, root) = setup("symlink-file");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let outside = root.parent().unwrap().join(format!(
            "ferrolap-q8-outside-file-{}-{}",
            std::process::id(),
            now.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&outside).unwrap();
        let escaped = outside.join("data.parquet#1");
        write_file(&escaped, ts(now, Duration::from_secs(200)));
        std::os::unix::fs::symlink(&escaped, root.join("data.parquet#1")).unwrap();

        let stats = store
            .collect_unpublished_staging(now, grace, margin, None)
            .unwrap();
        assert_eq!(stats.deleted, 0);
        assert!(escaped.exists(), "不得通过符号链接删除存储根外的文件");
        assert!(
            root.join("data.parquet#1")
                .symlink_metadata()
                .unwrap()
                .file_type()
                .is_symlink()
        );
        let _ = fs::remove_dir_all(&outside);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn collect_uses_bound_root_fd_if_path_is_replaced() {
        let tmp = TempRoot(temp_root("root-swap"));
        let store = DurableLocalFileSystem::open(&tmp.0).unwrap();
        let root = store.root().to_path_buf();
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let inside = root.join("inside.parquet#1");
        write_file(&inside, ts(now, Duration::from_secs(200)));

        let outside = root.parent().unwrap().join(format!(
            "ferrolap-q8-root-outside-{}-{}",
            std::process::id(),
            now.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&outside).unwrap();
        let escaped = outside.join("outside.parquet#1");
        write_file(&escaped, ts(now, Duration::from_secs(200)));

        let backup = root.parent().unwrap().join(format!(
            "ferrolap-q8-root-real-{}-{}",
            std::process::id(),
            now.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::rename(&root, &backup).unwrap();
        std::os::unix::fs::symlink(&outside, &root).unwrap();

        let stats = store
            .collect_unpublished_staging(now, grace, margin, None)
            .unwrap();
        assert_eq!(stats.deleted, 1);
        assert!(
            !backup.join("inside.parquet#1").exists(),
            "应清理打开时绑定的原根目录中的过期暂存"
        );
        assert!(
            escaped.exists(),
            "根路径被换成符号链接后不得清理链接指向的外部目录"
        );

        fs::remove_file(&root).ok();
        fs::rename(&backup, &root).ok();
        let _ = fs::remove_dir_all(&outside);
        drop(tmp);
    }

    #[cfg(unix)]
    #[test]
    fn listing_error_skips_all_deletes() {
        use std::os::unix::fs::PermissionsExt;
        let (_tmp, store, root) = setup("list-fail");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let expired = root.join("visible.parquet#1");
        write_file(&expired, ts(now, Duration::from_secs(200)));
        let blocked = root.join("blocked");
        fs::create_dir(&blocked).unwrap();
        write_file(
            &blocked.join("hidden.parquet#1"),
            ts(now, Duration::from_secs(200)),
        );
        let original = fs::metadata(&blocked).unwrap().permissions();
        fs::set_permissions(&blocked, fs::Permissions::from_mode(0o000)).unwrap();
        let result = store.collect_unpublished_staging(now, grace, margin, None);
        fs::set_permissions(&blocked, original).unwrap();
        if result.is_ok() {
            // 特权进程仍可能读到 000 目录，本用例不适用。
            return;
        }
        assert!(result.is_err(), "子目录列举失败应使整轮返回错误");
        assert!(expired.exists(), "列举失败时本轮不得删除已经看见的候选文件");
    }

    #[cfg(unix)]
    #[test]
    fn fifo_replacement_does_not_block_or_delete() {
        let (_tmp, store, root) = setup("fifo");
        let now = SystemTime::now();
        let grace = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let fifo = root.join("data.parquet#1");
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        // 无写端。若收集按阻塞方式打开，本测试会挂起。
        let started = std::time::Instant::now();
        let stats = store
            .collect_unpublished_staging(now, grace, margin, None)
            .unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "打开命名管道不得阻塞启动路径"
        );
        assert_eq!(stats.deleted, 0);
        assert!(fifo.exists());
    }
}
