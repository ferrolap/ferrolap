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

/// 文件名是否匹配 object_store 会隐藏的 `<名>#<数字>` 暂存约定。
///
/// 与 `object_store` 0.13.2 `is_valid_file_path` 一致：只看文件名中第一个
/// `#` 之后是否为非空纯数字后缀。
pub fn is_unpublished_staging_name(name: &str) -> bool {
    match name.split_once('#') {
        Some((_, suffix)) if !suffix.is_empty() => {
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
        let mut out = Vec::new();
        walk_staging(self.root(), self.root(), &mut out)?;
        Ok(out)
    }

    /// 按 §5.7 删除已超过宽限期、且不受在途事务保护的 `#<n>` 残留。
    ///
    /// 单条文件的元数据或删除失败只计入 [`StagedOrphanGcStats::failed`]，
    /// 不中断本轮；读目录失败则返回错误，由调用方跳过本轮。
    pub fn collect_unpublished_staging(
        &self,
        now: SystemTime,
        grace: Duration,
        margin: Duration,
        oldest_active_start: Option<SystemTime>,
    ) -> Result<StagedOrphanGcStats> {
        let entries = self.list_unpublished_staging()?;
        let mut stats = StagedOrphanGcStats {
            scanned: entries.len(),
            ..StagedOrphanGcStats::default()
        };
        for (path, modified) in entries {
            if should_collect_staged_orphan(now, modified, grace, margin, oldest_active_start) {
                match fs::remove_file(&path) {
                    Ok(()) => stats.deleted += 1,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        stats.deleted += 1;
                    }
                    Err(_) => stats.failed += 1,
                }
            } else {
                stats.retained += 1;
            }
        }
        Ok(stats)
    }
}

fn walk_staging(root: &Path, dir: &Path, out: &mut Vec<(PathBuf, SystemTime)>) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            return Err(Error::internal(format!(
                "read staging directory {}: {err}",
                dir.display()
            )));
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                return Err(Error::internal(format!(
                    "read staging directory {}: {err}",
                    dir.display()
                )));
            }
        };
        let path = entry.path();
        if !path.starts_with(root) {
            continue;
        }
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(_) => continue,
        };
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            walk_staging(root, &path, out)?;
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !is_unpublished_staging_name(name) {
            continue;
        }
        if let Ok(modified) = entry.metadata().and_then(|meta| meta.modified()) {
            out.push((path, modified));
        }
    }
    Ok(())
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
}
