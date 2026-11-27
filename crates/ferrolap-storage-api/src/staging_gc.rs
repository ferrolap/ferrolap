//! 泄漏的 `#<n>` 暂存清理（存储设计 §5.7）。
//!
//! `LocalFileSystem::list` 会隐藏 `<名>#<数字>` 临时文件，因此本模块对本地
//! 存储根做目录遍历。年龄按 `last_modified`（本机 mtime）计算，再减去
//! `gc_clock_skew_margin`；超过 `orphan_grace_period`、且不满足
//! `mtime + margin >= oldest_active_start` 的残留才删除。memory 后端没有磁盘
//! `#<n>`，调用方不挂接本地存储时为空操作。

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
            match resolve_staging_file(self.root_dir(), self.root(), &candidate.parts) {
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
        for part in dirs {
            dir = open_child_dir(Some(&dir), &path, part)?;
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

fn dir_list_path(dir: Option<&std::fs::File>, dir_path: &Path) -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        if let Some(dir) = dir {
            use std::os::fd::AsRawFd;
            return PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        }
        dir_path.to_path_buf()
    }
    #[cfg(not(target_os = "linux"))]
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
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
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
