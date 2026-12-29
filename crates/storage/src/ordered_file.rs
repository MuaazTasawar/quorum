//! The file under the database, which gets what is written to it in a better order.

use crate::snapshot::SYNC_EVERY;
use redb::backends::FileBackend;
use redb::{BackendError, StorageBackend};
use std::collections::BTreeMap;
use std::fs::File;
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard};

/// This much is collected before it is written. While it is, as much again may be.
const COLLECT_BYTES: usize = 16 << 20;
/// Pieces that lie next to each other are written together, up to this size.
const JOIN_BYTES: usize = 1 << 20;

/// Pieces of the file, by position. No two overlap.
type Pieces = BTreeMap<u64, Vec<u8>>;

/// The database writes page after page in no particular order. A disk that does a few thousand
/// operations a second takes minutes for that, however small the pages are. So they are collected
/// here, sorted, and written in runs.
///
/// And what is written is put on the disk every few megabytes. Left to itself the system would
/// collect a whole checkpoint and write it out in one go, and the log, which has to reach the same
/// disk before a write is acknowledged, would wait behind all of it.
///
/// Both are invisible to the database: a read finds what was written before it, and after a sync
/// everything is on the disk. Between two syncs it may not rely on any order anyway.
#[derive(Debug)]
pub(crate) struct OrderedFile {
    file: FileBackend,
    waiting: Mutex<Waiting>,
    /// Held while pieces are written, so that a sync waits for them.
    writing: Mutex<()>,
}

#[derive(Debug, Default)]
struct Waiting {
    collected: Pieces,
    collected_bytes: usize,
    /// On their way to the file: a read must look here too.
    leaving: Arc<Pieces>,
    /// Something was not written, and the file is not what the database takes it for.
    failed: bool,
}

/// Whether a part of the file is in some pieces.
enum Found<'a> {
    No,
    Whole(&'a [u8]),
    /// Some of it, or in several pieces.
    Partly,
}

fn find(pieces: &Pieces, offset: u64, len: usize) -> Found<'_> {
    let end = offset + len as u64;
    // Pieces do not overlap: only the last that begins before the end can reach furthest back.
    let Some((&start, piece)) = pieces.range(..end).next_back() else {
        return Found::No;
    };
    let piece_end = start + piece.len() as u64;
    if piece_end <= offset {
        Found::No
    } else if start <= offset && end <= piece_end {
        let from = (offset - start) as usize;
        Found::Whole(&piece[from..from + len])
    } else {
        Found::Partly
    }
}

impl OrderedFile {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file: FileBackend::new(file),
            waiting: Mutex::default(),
            writing: Mutex::new(()),
        }
    }

    fn waiting(&self) -> Result<MutexGuard<'_, Waiting>, BackendError> {
        let waiting = self.waiting.lock().expect("nobody panics while holding it");
        if waiting.failed {
            let error = std::io::Error::other("an earlier write to the file failed");
            return Err(BackendError::Io(error));
        }
        Ok(waiting)
    }

    /// Writes what was collected. Reads go on meanwhile.
    fn write_out(&self) -> Result<(), BackendError> {
        let _writing = self.writing.lock().unwrap_or_else(|e| e.into_inner());
        let pieces = {
            let mut waiting = self.waiting()?;
            waiting.collected_bytes = 0;
            waiting.leaving = Arc::new(std::mem::take(&mut waiting.collected));
            waiting.leaving.clone()
        };
        let written = self.write_in_order(&pieces);
        let mut waiting = self.waiting()?;
        // If it failed they stay where reads find them, but nothing else is taken any more.
        waiting.failed = written.is_err();
        if written.is_ok() {
            waiting.leaving = Arc::default();
        }
        written
    }

    fn write_in_order(&self, pieces: &Pieces) -> Result<(), BackendError> {
        let mut unsynced = 0;
        let mut write = |offset: u64, run: &[u8]| {
            self.file.write(offset, run)?;
            unsynced += run.len();
            if unsynced >= SYNC_EVERY {
                unsynced = 0;
                self.file.sync_data()?;
            }
            Ok::<_, BackendError>(())
        };
        let mut run_start = 0;
        let mut run: Vec<u8> = Vec::new();
        for (&offset, piece) in pieces {
            let follows = run_start + run.len() as u64 == offset;
            if !run.is_empty() && (!follows || run.len() + piece.len() > JOIN_BYTES) {
                write(run_start, &run)?;
                run.clear();
            }
            if run.is_empty() {
                run_start = offset;
            }
            run.extend_from_slice(piece);
        }
        if !run.is_empty() {
            write(run_start, &run)?;
        }
        Ok(())
    }
}

type Position = Bound<u64>;

impl StorageBackend for OrderedFile {
    fn len(&self) -> Result<u64, BackendError> {
        self.file.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        {
            let waiting = self.waiting()?;
            let mut partly = false;
            for pieces in [&waiting.collected, &*waiting.leaving] {
                match find(pieces, offset, out.len()) {
                    Found::No => {}
                    Found::Whole(piece) if !partly => {
                        out.copy_from_slice(piece);
                        return Ok(());
                    }
                    Found::Whole(_) | Found::Partly => partly = true,
                }
            }
            if !partly {
                drop(waiting);
                return self.file.read(offset, out);
            }
        }
        self.write_out()?;
        self.file.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.write_out()?;
        self.file.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.write_out()?;
        self.file.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        loop {
            let mut waiting = self.waiting()?;
            let same = waiting.collected.get(&offset).map(Vec::len);
            let replaces = same == Some(data.len());
            if !replaces && !matches!(find(&waiting.collected, offset, data.len()), Found::No) {
                // The database put other pages there since: rare, and not worth taking apart.
                drop(waiting);
                self.write_out()?;
                continue;
            }
            waiting.collected.insert(offset, data.to_vec());
            if !replaces {
                waiting.collected_bytes += data.len();
            }
            let full = waiting.collected_bytes >= COLLECT_BYTES;
            drop(waiting);
            return if full { self.write_out() } else { Ok(()) };
        }
    }

    fn close(&self) -> Result<(), BackendError> {
        // After a failure there is nothing left to save.
        let written = self.write_out();
        self.file.close()?;
        written
    }

    fn try_lock_range(&self, start: Position, end: Position) -> Result<bool, BackendError> {
        self.file.try_lock_range(start, end)
    }
    fn try_lock_shared_range(&self, start: Position, end: Position) -> Result<bool, BackendError> {
        self.file.try_lock_shared_range(start, end)
    }
    fn lock_range(&self, start: Position, end: Position) -> Result<(), BackendError> {
        self.file.lock_range(start, end)
    }
    fn lock_shared_range(&self, start: Position, end: Position) -> Result<(), BackendError> {
        self.file.lock_shared_range(start, end)
    }
    fn unlock_range(&self, start: Position, end: Position) -> Result<(), BackendError> {
        self.file.unlock_range(start, end)
    }
    fn query_lock_range(&self, start: Position, end: Position) -> Result<bool, BackendError> {
        self.file.query_lock_range(start, end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestFile(std::path::PathBuf);

    impl TestFile {
        fn new(name: &str) -> (Self, OrderedFile) {
            let name = format!("quorum-ordered-{}-{name}", std::process::id());
            let path = std::env::temp_dir().join(name);
            let mut options = std::fs::OpenOptions::new();
            let options = options.read(true).write(true).create(true).truncate(true);
            let file = OrderedFile::new(options.open(&path).unwrap());
            (Self(path), file)
        }

        fn bytes(&self) -> Vec<u8> {
            std::fs::read(&self.0).unwrap()
        }
    }

    impl Drop for TestFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn a_read_finds_what_was_written_and_a_sync_puts_it_in_the_file() {
        let (path, file) = TestFile::new("plain");
        file.set_len(100).unwrap();
        file.write(20, &[2; 10]).unwrap();
        file.write(10, &[1; 10]).unwrap();
        assert_eq!(path.bytes(), [0; 100], "collected");
        let mut out = [9; 5];
        file.read(12, &mut out).unwrap();
        assert_eq!(out, [1; 5]);
        file.read(50, &mut out).unwrap();
        assert_eq!(out, [0; 5]);
        file.write(20, &[3; 10]).unwrap();
        file.sync_data().unwrap();
        let expected = [vec![0; 10], vec![1; 10], vec![3; 10], vec![0; 70]].concat();
        assert_eq!(path.bytes(), expected);
    }

    /// Pages of all sizes, written, replaced and read in any order, against an array.
    #[test]
    fn any_order_of_writes_and_reads_is_like_a_plain_file() {
        let (path, file) = TestFile::new("random");
        const LEN: usize = 4096;
        file.set_len(LEN as u64).unwrap();
        let mut expected = vec![0u8; LEN];
        let mut random = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = |limit: usize| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            (random >> 8) as usize % limit
        };
        for step in 0..20_000 {
            let size = 16 << below(4);
            let offset = below(LEN / size) * size;
            match below(100) {
                0 => {
                    file.sync_data().unwrap();
                    assert_eq!(path.bytes(), expected, "step {step}");
                }
                1..50 => {
                    let data = vec![below(256) as u8; size];
                    file.write(offset as u64, &data).unwrap();
                    expected[offset..offset + size].copy_from_slice(&data);
                }
                _ => {
                    let mut out = vec![0; size];
                    file.read(offset as u64, &mut out).unwrap();
                    assert_eq!(out, expected[offset..offset + size], "step {step}");
                }
            }
        }
        file.close().unwrap();
        assert_eq!(path.bytes(), expected);
    }

    #[test]
    fn a_large_amount_is_written_without_waiting_for_a_sync() {
        let (path, file) = TestFile::new("large");
        let piece = vec![7; 1 << 20];
        file.set_len(40 << 20).unwrap();
        for i in (0..40).rev() {
            file.write(i << 20, &piece).unwrap();
        }
        let written = path.bytes().iter().filter(|&&b| b == 7).count();
        assert_eq!(written, (40 << 20) / COLLECT_BYTES * COLLECT_BYTES);
        let mut out = [0; 10];
        file.read(5, &mut out).unwrap();
        assert_eq!(out, [7; 10]);
    }

    /// Linux only: a file open for reading cannot be written.
    #[cfg(target_os = "linux")]
    #[test]
    fn after_a_failed_write_nothing_is_taken_any_more() {
        let (path, _) = TestFile::new("failed");
        let file = OrderedFile::new(File::open(&path.0).unwrap());
        file.write(0, &[1; 10]).unwrap();
        assert!(file.sync_data().is_err());
        assert!(file.sync_data().is_err(), "not forgotten");
        assert!(file.write(0, &[1; 10]).is_err());
        assert!(file.read(0, &mut [0; 1]).is_err());
    }
}
