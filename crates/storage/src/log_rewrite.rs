//! Trimming the log without stopping the node: the new, shorter log file is written next to the
//! old one, by any thread and however long it takes, while the node keeps appending to the old
//! one. Only the last step needs the node's storage: add the few entries appended meanwhile and
//! rename the new file into place.
//!
//! A crash at any moment leaves one complete log: the old file until the rename, the new one
//! after it. Both hold every entry the node ever acknowledged that its snapshot does not cover.

use crate::persistence::{check_continues_after, PersistenceError};
use crate::snapshot::SteadyWriter;
use crate::wal::{encode_record, header, WalError};
use raft_core::LogEntry;
use std::borrow::Borrow;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const TMP_EXTENSION: &str = "trim.tmp";
const WRITE_BUFFER: usize = 1 << 20;

/// Permission to write a new log file without the entries up to `after`, for the log as it is
/// now. See `Persistence::begin_log_rewrite`.
#[derive(Debug)]
pub struct LogRewrite {
    tmp_path: PathBuf,
    after: u64,
    generation: u64,
}

impl LogRewrite {
    pub(crate) fn new(wal_path: &Path, after: u64, generation: u64) -> Self {
        // Never the same name twice: a file given up on may still be about to be deleted.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let extension = format!("{}-{n}.{TMP_EXTENSION}", std::process::id());
        Self {
            tmp_path: wal_path.with_extension(extension),
            after,
            generation,
        }
    }

    /// Writes the new file, durably. `kept` is every entry the log holds after the ones that go.
    pub fn write(self, kept: &[impl Borrow<LogEntry>]) -> Result<RewrittenLog, PersistenceError> {
        let file = OpenOptions::new()
            .create_new(true)
            .append(true) // it becomes the file the log is appended to
            .read(true)
            .open(&self.tmp_path)?;
        // From here on a failure deletes the half-written file.
        let mut new = RewrittenLog {
            file: Some(file),
            tmp_path: self.tmp_path,
            through: self.after,
            generation: self.generation,
        };
        new.write_all(&header(), kept)?;
        Ok(new)
    }
}

/// A complete, durable log file that is not the node's log yet. Dropped without being adopted
/// (`Persistence::adopt_rewritten_log`), the file is deleted.
#[derive(Debug)]
pub struct RewrittenLog {
    /// `None` once it has been adopted.
    file: Option<File>,
    tmp_path: PathBuf,
    through: u64,
    generation: u64,
}

impl RewrittenLog {
    /// The index of the last entry it covers.
    pub fn through(&self) -> u64 {
        self.through
    }

    /// Which state of the log it was written from.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Adds entries that were appended to the log since, durably. They must continue where
    /// this file ends.
    pub fn extend(&mut self, since: &[impl Borrow<LogEntry>]) -> Result<(), PersistenceError> {
        if since.is_empty() {
            return Ok(());
        }
        self.write_all(&[], since)
    }

    fn write_all(
        &mut self,
        start: &[u8],
        entries: &[impl Borrow<LogEntry>],
    ) -> Result<(), PersistenceError> {
        check_continues_after(self.through, entries)?;
        let file = self.file.as_mut().expect("not adopted yet");
        let mut out = BufWriter::with_capacity(WRITE_BUFFER, SteadyWriter::new(file));
        out.write_all(start)?;
        let mut record = Vec::new();
        for entry in entries.iter().map(Borrow::borrow) {
            record.clear();
            encode_record(entry, &mut record)?;
            out.write_all(&record)?;
        }
        out.flush()?;
        drop(out);
        file.sync_all()?;
        self.through += entries.len() as u64;
        Ok(())
    }

    /// Hands the file over to `swap`, which is to rename it into place. Should that fail, the
    /// file is deleted.
    pub(crate) fn hand_over(
        mut self,
        swap: impl FnOnce(File, &Path) -> Result<(), WalError>,
    ) -> Result<(), WalError> {
        let file = self.file.take().expect("not adopted yet");
        let swapped = swap(file, &self.tmp_path);
        if swapped.is_err() {
            // After the rename there is nothing left by this name.
            let _ = std::fs::remove_file(&self.tmp_path);
        }
        swapped
    }
}

impl Drop for RewrittenLog {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            drop(file); // before it is deleted
            let _ = std::fs::remove_file(&self.tmp_path);
        }
    }
}

/// Deletes the unfinished log files a process left in `dir` when it died while writing one.
pub(crate) fn remove_leftovers(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("wal.") && name.ends_with(TMP_EXTENSION) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KvStore, Persistence, SnapshotMetadata, Wal, WAL_FILE};
    use raft_core::Membership;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::SeqCst);
            let name = format!("quorum-rewrite-{}-{n}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            let _ = std::fs::remove_dir_all(&dir);
            Self(dir)
        }

        fn indices(&self) -> Vec<u64> {
            let entries = Wal::replay(self.0.join(WAL_FILE)).unwrap();
            entries.iter().map(|e| e.index).collect()
        }

        fn unfinished(&self) -> usize {
            std::fs::read_dir(&self.0)
                .unwrap()
                .filter(|e| {
                    let name = e.as_ref().unwrap().file_name();
                    name.to_string_lossy().ends_with(TMP_EXTENSION)
                })
                .count()
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn entries(range: std::ops::RangeInclusive<u64>) -> Vec<LogEntry> {
        range
            .map(|index| LogEntry {
                term: 1,
                index,
                command: format!("cmd-{index}").into_bytes(),
            })
            .collect()
    }

    /// Entries 1 to 8 in the log and a snapshot through 5.
    fn node(dir: &TestDir) -> Persistence {
        let mut p = Persistence::open(&dir.0).unwrap().persistence;
        p.append_batch(&entries(1..=8)).unwrap();
        let metadata = SnapshotMetadata {
            last_included_index: 5,
            last_included_term: 1,
            membership: Membership::new([1, 2, 3].map(|id| (id, String::new()))),
        };
        p.save_snapshot_only(metadata, &KvStore::default()).unwrap();
        p
    }

    #[test]
    fn what_is_appended_while_the_new_file_is_written_is_in_it_at_the_end() {
        let dir = TestDir::new();
        let mut p = node(&dir);
        let rewrite = p.begin_log_rewrite(4).unwrap();
        p.append_batch(&entries(9..=10)).unwrap();
        let mut rewritten = rewrite.write(&entries(5..=8)).unwrap();
        assert_eq!(rewritten.through(), 8);
        assert_eq!(dir.indices(), (1..=10).collect::<Vec<_>>(), "still the log");

        rewritten.extend(&entries(9..=10)).unwrap();
        p.append_batch(&entries(11..=12)).unwrap();
        assert_eq!(rewritten.through(), 10);
        let syncs = p.wal_sync_count();
        p.adopt_rewritten_log(rewritten, &entries(11..=12)).unwrap();
        assert_eq!(p.wal_sync_count(), syncs + 1);
        assert_eq!(dir.indices(), (5..=12).collect::<Vec<_>>());
        assert_eq!(dir.unfinished(), 0);

        // And that is the file the node goes on with.
        p.append_batch(&entries(13..=13)).unwrap();
        assert_eq!(dir.indices(), (5..=13).collect::<Vec<_>>());
        drop(p);
        let recovered = Persistence::open(&dir.0).unwrap();
        assert_eq!(recovered.entries, entries(6..=13));
    }

    #[test]
    fn everything_can_go_and_the_log_goes_on() {
        let dir = TestDir::new();
        let mut p = node(&dir);
        p.truncate_from(6).unwrap();
        let rewritten = p
            .begin_log_rewrite(5)
            .unwrap()
            .write(crate::persistence::NO_ENTRIES)
            .unwrap();
        p.adopt_rewritten_log(rewritten, crate::persistence::NO_ENTRIES)
            .unwrap();
        assert!(dir.indices().is_empty());
        p.append_batch(&entries(6..=6)).unwrap();
        assert_eq!(dir.indices(), vec![6]);
    }

    #[test]
    fn a_file_written_from_a_log_that_was_replaced_since_is_refused() {
        type Change = fn(&mut Persistence);
        let changes: [Change; 3] = [
            |p| p.truncate_from(8).unwrap(),
            |p| p.compact_log_through(3, &entries(4..=8)).unwrap(),
            |p| {
                // Truncated, and written again: as long as before, but not the same log.
                p.truncate_from(8).unwrap();
                p.append_batch(&entries(8..=8)).unwrap();
            },
        ];
        for change in changes {
            let dir = TestDir::new();
            let mut p = node(&dir);
            let rewritten = p.begin_log_rewrite(4).unwrap();
            let rewritten = rewritten.write(&entries(5..=8)).unwrap();
            assert!(p.is_current(&rewritten));
            change(&mut p);
            assert!(!p.is_current(&rewritten));
            let before = dir.indices();
            let refused = p
                .adopt_rewritten_log(rewritten, crate::persistence::NO_ENTRIES)
                .unwrap_err();
            assert!(matches!(refused, PersistenceError::StaleLogRewrite));
            assert!(!refused.leaves_log_in_doubt());
            assert_eq!(dir.indices(), before);
            assert_eq!(dir.unfinished(), 0, "deleted");
        }
    }

    #[test]
    fn a_file_with_a_gap_is_never_made_and_the_log_stays_as_it_was() {
        let dir = TestDir::new();
        let mut p = node(&dir);
        let gap = p.begin_log_rewrite(4).unwrap().write(&entries(6..=8));
        assert!(matches!(
            gap,
            Err(PersistenceError::LogGap {
                expected: 5,
                found: 6
            })
        ));
        assert_eq!(dir.unfinished(), 0);

        p.append_batch(&entries(9..=10)).unwrap();
        let rewritten = p.begin_log_rewrite(4).unwrap();
        let rewritten = rewritten.write(&entries(5..=8)).unwrap();
        let gap = p.adopt_rewritten_log(rewritten, &entries(10..=10));
        assert!(matches!(
            gap,
            Err(PersistenceError::LogGap {
                expected: 9,
                found: 10
            })
        ));
        assert_eq!(dir.unfinished(), 0);
        p.append_batch(&entries(11..=11)).unwrap();
        assert_eq!(dir.indices(), (1..=11).collect::<Vec<_>>());
    }

    #[test]
    fn only_what_the_snapshot_covers_may_go() {
        let dir = TestDir::new();
        let p = node(&dir);
        assert!(matches!(
            p.begin_log_rewrite(6),
            Err(PersistenceError::CompactBeyondSnapshot {
                requested: 6,
                snapshot: 5
            })
        ));
        assert!(p.begin_log_rewrite(5).is_ok());
    }

    #[test]
    fn a_file_that_cannot_be_put_in_place_leaves_the_log_in_use() {
        let dir = TestDir::new();
        let mut p = node(&dir);
        let rewritten = p.begin_log_rewrite(4).unwrap();
        let rewritten = rewritten.write(&entries(5..=8)).unwrap();
        std::fs::remove_file(&rewritten.tmp_path).unwrap();
        let failed = p
            .adopt_rewritten_log(rewritten, crate::persistence::NO_ENTRIES)
            .unwrap_err();
        assert!(!failed.leaves_log_in_doubt(), "{failed}");
        p.append_batch(&entries(9..=9)).unwrap();
        assert_eq!(dir.indices(), (1..=9).collect::<Vec<_>>());
    }

    #[test]
    fn a_crash_before_the_swap_loses_nothing_and_the_file_is_cleared_away() {
        let dir = TestDir::new();
        let mut p = node(&dir);
        let rewritten = p.begin_log_rewrite(4).unwrap();
        let rewritten = rewritten.write(&entries(5..=8)).unwrap();
        p.append_batch(&entries(9..=9)).unwrap();
        drop(p);
        let left_behind = dir.0.join("wal.123-0.trim.tmp");
        std::fs::copy(&rewritten.tmp_path, &left_behind).unwrap();
        drop(rewritten);
        assert_eq!(dir.unfinished(), 1);

        let recovered = Persistence::open(&dir.0).unwrap();
        assert_eq!(recovered.entries, entries(6..=9));
        assert_eq!(dir.unfinished(), 0);
    }
}
