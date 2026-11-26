use std::fmt;
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

/// Exclusive OS file lock on a data directory's `LOCK` file.
#[derive(Debug)]
pub struct DataDirLock {
    _file: File,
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
        Ok(Self { _file: file })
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
