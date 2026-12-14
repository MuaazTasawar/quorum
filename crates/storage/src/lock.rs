//! One process per storage directory.
//!
//! Two nodes pointed at the same directory would both append to one log and overwrite each
//! other's term and vote: the log stops meaning anything, silently. So a node holds an
//! exclusive lock on a `LOCK` file in its directory for as long as it runs. The operating
//! system drops the lock when the process ends, however it ends (a crash or `kill -9`
//! included), so a stale lock never blocks a restart; the file itself can stay.
//!
//! Windows: the file is opened with no sharing, so no other handle can open it.
//! Unix: `flock(LOCK_EX | LOCK_NB)`, which also conflicts within one process.

use std::fs::File;
use std::path::{Path, PathBuf};

/// The file the lock is held on, inside the storage directory.
pub const LOCK_FILE: &str = "LOCK";

/// Why a storage directory could not be locked.
#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error(
        "the storage directory {0:?} is in use by another running node (it holds the lock on its \
         LOCK file); two nodes sharing one directory would corrupt its log. Give each node its own \
         QUORUM_STORAGE_DIR, or stop the other process"
    )]
    InUse(PathBuf),
    #[error("cannot lock the storage directory {0:?}: {1}")]
    Io(PathBuf, std::io::Error),
}

/// An exclusive lock on a storage directory, held until this value is dropped.
#[derive(Debug)]
pub struct DirLock {
    _file: File,
}

impl DirLock {
    /// Locks `dir`, which must exist. Fails at once (never waits) if another holder has it.
    pub fn acquire(dir: &Path) -> Result<Self, LockError> {
        let path = dir.join(LOCK_FILE);
        match platform::lock(&path) {
            Ok(file) => Ok(Self { _file: file }),
            Err(e) if platform::is_held_elsewhere(&e) => Err(LockError::InUse(dir.to_path_buf())),
            Err(e) => Err(LockError::Io(dir.to_path_buf(), e)),
        }
    }
}

#[cfg(windows)]
mod platform {
    use std::fs::{File, OpenOptions};
    use std::os::windows::fs::OpenOptionsExt;
    use std::path::Path;

    /// ERROR_SHARING_VIOLATION and ERROR_LOCK_VIOLATION.
    const HELD: [i32; 2] = [32, 33];

    pub fn lock(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .share_mode(0)
            .open(path)
    }

    pub fn is_held_elsewhere(error: &std::io::Error) -> bool {
        error
            .raw_os_error()
            .is_some_and(|code| HELD.contains(&code))
    }
}

#[cfg(unix)]
mod platform {
    use std::fs::{File, OpenOptions};
    use std::os::unix::io::AsRawFd;
    use std::path::Path;

    pub fn lock(path: &Path) -> std::io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        // SAFETY: a valid descriptor, owned by `file` for the call's duration.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(file)
    }

    pub fn is_held_elsewhere(error: &std::io::Error) -> bool {
        error.kind() == std::io::ErrorKind::WouldBlock
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("quorum-lock-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_second_holder_is_refused_until_the_first_lets_go() {
        let dir = scratch("second");
        let first = DirLock::acquire(&dir).unwrap();
        let refused = DirLock::acquire(&dir).unwrap_err();
        assert!(matches!(refused, LockError::InUse(_)), "{refused:?}");
        assert!(refused.to_string().contains("QUORUM_STORAGE_DIR"));
        drop(first);
        // Released on drop (and by the OS on any exit), so a restart is never blocked, even
        // though the LOCK file is still there.
        assert!(dir.join(LOCK_FILE).exists());
        DirLock::acquire(&dir).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn other_directories_are_independent() {
        let (a, b) = (scratch("a"), scratch("b"));
        let _first = DirLock::acquire(&a).unwrap();
        DirLock::acquire(&b).unwrap();
        let _ = std::fs::remove_dir_all(&a);
        let _ = std::fs::remove_dir_all(&b);
    }
}
