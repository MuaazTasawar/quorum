//! Log entries in a file of their own, so that they need not be held in memory.
//!
//! A leader keeps its log for a node that is being sent a snapshot, and with much data that takes
//! long: everything written meanwhile would pile up in memory. These files are not what makes the
//! entries durable, the log file still has them all. They are only somewhere to read them from,
//! and are deleted when they are not needed any more, or at the next start.

use crate::persistence::PersistenceError;
use crate::snapshot::SteadyWriter;
use crate::wal::{encode_record, read_record};
use raft_core::LogEntry;
use std::borrow::Borrow;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

const FILE_PREFIX: &str = "stored-";
const FILE_EXTENSION: &str = ".entries";
const WRITE_BUFFER: usize = 1 << 20;

/// A file with consecutive entries of the log. Deleted when this is dropped.
#[derive(Debug)]
pub struct StoredLog {
    /// `None` only while it is being dropped.
    file: Option<Mutex<File>>,
    path: PathBuf,
    first: u64,
    /// Where each entry's record begins, and where the last one ends.
    offsets: Vec<u64>,
}

impl StoredLog {
    /// Writes `entries`, which must be consecutive, to a new file in `dir`.
    pub fn write(
        dir: &Path,
        entries: &[impl Borrow<LogEntry>],
    ) -> Result<StoredLog, PersistenceError> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!(
            "{FILE_PREFIX}{}-{n}{FILE_EXTENSION}",
            std::process::id()
        ));
        let mut file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let mut offsets = vec![0];
        let mut write = || -> Result<(), PersistenceError> {
            let mut out = BufWriter::with_capacity(WRITE_BUFFER, SteadyWriter::new(&mut file));
            let (mut record, mut end) = (Vec::new(), 0);
            for entry in entries.iter().map(Borrow::borrow) {
                record.clear();
                encode_record(entry, &mut record)?;
                out.write_all(&record)?;
                end += record.len() as u64;
                offsets.push(end);
            }
            Ok(out.flush()?)
        };
        let written = write();
        // From here on a failure deletes the file.
        let stored = Self {
            file: Some(Mutex::new(file)),
            path,
            first: entries.first().map_or(0, |e| e.borrow().index),
            offsets,
        };
        written.map(|()| stored)
    }

    /// The `count` entries from index `first` on.
    pub fn read(&self, first: u64, count: usize) -> Result<Vec<LogEntry>, PersistenceError> {
        let missing = || std::io::Error::from(std::io::ErrorKind::NotFound);
        let start = first.checked_sub(self.first).ok_or_else(missing)? as usize;
        let from = *self.offsets.get(start).ok_or_else(missing)?;
        let to = *self.offsets.get(start + count).ok_or_else(missing)?;
        let mut bytes = vec![0; (to - from) as usize];
        {
            let file = self.file.as_ref().expect("there until it is dropped");
            let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
            file.seek(SeekFrom::Start(from))?;
            file.read_exact(&mut bytes)?;
        }
        let mut entries = Vec::with_capacity(count);
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let (entry, length) = read_record(rest, from + (bytes.len() - rest.len()) as u64)?;
            entries.push(entry);
            rest = &rest[length..];
        }
        Ok(entries)
    }
}

impl Drop for StoredLog {
    fn drop(&mut self) {
        self.file = None; // closed before it is deleted
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Deletes the files a process left in `dir` when it ended.
pub(crate) fn remove_leftovers(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(FILE_PREFIX) && name.ends_with(FILE_EXTENSION) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Persistence;

    fn directory(name: &str) -> PathBuf {
        let name = format!("quorum-stored-{name}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn entries() -> Vec<LogEntry> {
        let entry = |index| LogEntry {
            term: index / 3,
            index,
            command: vec![index as u8; (index % 7) as usize * 1000],
        };
        (5..=40).map(entry).collect()
    }

    #[test]
    fn every_part_of_what_was_stored_can_be_read() {
        let dir = directory("read");
        let stored = StoredLog::write(&dir, &entries()).unwrap();
        for first in 5..=40u64 {
            for count in 0..=(41 - first) as usize {
                let start = (first - 5) as usize;
                let expected = &entries()[start..start + count];
                assert_eq!(stored.read(first, count).unwrap(), expected);
            }
        }
        assert!(stored.read(4, 1).is_err());
        assert!(stored.read(40, 2).is_err());
        assert!(stored.read(50, 1).is_err());
        let path = stored.path.clone();
        assert!(path.exists());
        drop(stored);
        assert!(!path.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn damage_is_reported() {
        let dir = directory("damage");
        let stored = StoredLog::write(&dir, &entries()).unwrap();
        let mut bytes = std::fs::read(&stored.path).unwrap();
        let place = stored.offsets[3] as usize + 50;
        bytes[place] ^= 1;
        std::fs::write(&stored.path, bytes).unwrap();
        assert_eq!(stored.read(5, 3).unwrap().len(), 3);
        let error = stored.read(8, 1).unwrap_err().to_string();
        assert!(error.contains("checksum"), "{error}");
        drop(stored);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn files_of_a_process_that_was_killed_are_deleted_at_the_next_start() {
        let dir = directory("leftovers");
        let stored = StoredLog::write(&dir, &entries()).unwrap();
        let left_behind = dir.join("stored-1-0.entries");
        std::fs::copy(&stored.path, &left_behind).unwrap();
        drop(stored);
        drop(Persistence::open(&dir).unwrap());
        assert!(!left_behind.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
