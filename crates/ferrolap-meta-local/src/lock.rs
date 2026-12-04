use std::fmt;
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

/// Exclusive OS file lock on a data directory's `LOCK` file.
#[derive(Debug)]
pub struct DataDirLock {
    file: File,
}

/// Failure to prepare or acquire a data directory's file lock.
#[derive(Debug)]
pub struct DataDirLockError {
    path: PathBuf,
    action: &'static str,
    source: io::Error,
}

impl DataDirLock {
    /// Create `data_dir` if needed, open or create `<data_dir>/LOCK`, and
    /// acquire an exclusive, non-blocking, process-owned file lock.
    ///
    /// The lock is released when this value is dropped, and also when the
    /// process exits (including SIGKILL), so a later process can acquire it.
    ///
    /// `std::fs::File` opens the descriptor with `O_CLOEXEC`. Drop also calls
    /// [`File::unlock`] before the descriptor is closed. `flock` belongs to
    /// the open file description: closing one fd does not release the lock
    /// while another process still holds a duplicate from `dup` or from the
    /// window between `fork` and `exec`. `LOCK_UN` releases that description
    /// immediately.
    pub fn acquire(data_dir: impl AsRef<Path>) -> Result<Self, DataDirLockError> {
        let data_dir = data_dir.as_ref();
        let path = data_dir.join("LOCK");
        let error = |action, source| DataDirLockError {
            path: path.clone(),
            action,
            source,
        };

        fs::create_dir_all(data_dir)
            .map_err(|source| error("create data directory for", source))?;
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| error("open", source))?;
        file.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => error(
                "acquire (held by another process)",
                io::ErrorKind::WouldBlock.into(),
            ),
            TryLockError::Error(source) => error("acquire", source),
        })?;
        Ok(Self { file })
    }
}

impl Drop for DataDirLock {
    fn drop(&mut self) {
        // Ignore the error: Drop cannot report it, and the descriptor is
        // closed next either way.
        let _ = self.file.unlock();
    }
}

impl fmt::Display for DataDirLockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {}: {}",
            self.action,
            self.path.display(),
            self.source
        )
    }
}

impl std::error::Error for DataDirLockError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    #[test]
    fn drop_unlocks_even_when_a_dup_fd_is_still_open() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("ferrolap-lock-dup-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("LOCK");
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .unwrap();
        file.try_lock().unwrap();
        // dup shares the open file description, so it shares the flock.
        let dup = file.try_clone().unwrap();
        let guard = DataDirLock { file };
        #[cfg(target_os = "linux")]
        assert!(
            linux_lock_fd_is_cloexec(&path),
            "LOCK must be opened with O_CLOEXEC"
        );
        drop(guard);
        DataDirLock::acquire(&dir).expect("reacquire while a dup of the lock fd is still open");
        drop(dup);
        let _ = fs::remove_dir_all(&dir);
    }

    /// `flags:` in `/proc/self/fdinfo` is octal and includes `O_CLOEXEC`.
    #[cfg(target_os = "linux")]
    fn linux_lock_fd_is_cloexec(lock_path: &Path) -> bool {
        const O_CLOEXEC: u32 = 0o2000000;
        let canon = fs::canonicalize(lock_path).unwrap();
        let mut saw_fd = false;
        for entry in fs::read_dir("/proc/self/fd").unwrap() {
            let entry = entry.unwrap();
            let Ok(target) = fs::read_link(entry.path()) else {
                continue;
            };
            let Ok(target) = fs::canonicalize(&target) else {
                continue;
            };
            if target != canon {
                continue;
            }
            saw_fd = true;
            let info =
                fs::read_to_string(Path::new("/proc/self/fdinfo").join(entry.file_name())).unwrap();
            let mut cloexec = false;
            for line in info.lines() {
                let Some(rest) = line.strip_prefix("flags:") else {
                    continue;
                };
                let flags = u32::from_str_radix(rest.trim(), 8).unwrap();
                cloexec = flags & O_CLOEXEC != 0;
            }
            if !cloexec {
                return false;
            }
        }
        saw_fd
    }
}
