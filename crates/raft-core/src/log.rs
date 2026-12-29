use crate::state::Term;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;

/// A single entry in the replicated log. `command` is opaque bytes at this layer -
/// raft-core doesn't know or care that it's a KV Put/Delete; that's the storage
/// crate's state machine's job to interpret once the entry is committed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// The term in which this entry was created by a leader. Used for the
    /// log-matching property: two entries with the same (index, term) are
    /// guaranteed to hold the same command, and every entry up to that point
    /// in both logs is identical.
    pub term: Term,
    /// 1-indexed position in the log. Index 0 is reserved as a sentinel
    /// "before the log starts" entry, never actually stored.
    pub index: u64,
    pub command: Vec<u8>,
}

/// What `Log::install_snapshot_point` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotInstall {
    /// The log already starts at or past this snapshot point: nothing changed.
    Ignored,
    /// The log held the snapshot's last entry (same index and term), so the
    /// entries after it were kept (Raft paper §7, step 6).
    KeptSuffix,
    /// The log did not match the snapshot and was discarded entirely (§7, step 7).
    ReplacedLog,
}

/// Asked to compact past the end of the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeyondLog {
    pub requested: u64,
    pub last_index: u64,
}

/// What an entry costs in a message besides its command: index, term, length prefix.
pub const ENTRY_OVERHEAD_BYTES: usize = 24;

fn size_of(entry: &LogEntry) -> u64 {
    (entry.command.len() + ENTRY_OVERHEAD_BYTES) as u64
}

/// Entries of the log that were moved from memory to a file.
pub trait StoredEntries: std::fmt::Debug + Send + Sync {
    /// The `count` entries from index `first` on, all of which it was given. It must not return
    /// anything else, so if they cannot be read it has to stop the node.
    fn read(&self, first: u64, count: usize) -> Vec<LogEntry>;
}

/// What the log still knows of entries that are in a file.
#[derive(Debug)]
struct Stored {
    first: u64,
    /// Of each entry the term, and its size as `size_of` counts it.
    entries: Vec<(Term, u64)>,
    source: Arc<dyn StoredEntries>,
}

impl Stored {
    fn last(&self) -> u64 {
        self.first + self.entries.len() as u64 - 1
    }
}

/// In-memory view of the replicated log. The storage crate is responsible for
/// durability (WAL); this type is the logical structure raft-core's election
/// and replication logic reasons about.
///
/// After compaction the log no longer starts at index 1. Everything up to
/// `base_index` has been folded into a snapshot and discarded; only its index and
/// term are remembered (`base_index` / `base_term`), because the log-matching check
/// for the first retained entry needs the term of the entry just before it.
#[derive(Debug, Default)]
pub struct Log {
    /// Index of the last entry covered by the snapshot (0 if there is none).
    base_index: u64,
    /// Term of that entry.
    base_term: Term,
    /// The oldest entries, if they were moved to files (see [`store`](Self::store)). The first of
    /// these may begin before `base_index`.
    stored: VecDeque<Stored>,
    /// The entries after those, contiguous. Shared, so that a thread that writes them to a file
    /// need not have a copy of them all.
    entries: Vec<Arc<LogEntry>>,
    /// What `entries` take.
    memory_bytes: u64,
}

impl Log {
    pub fn new() -> Self {
        Self::default()
    }

    /// Reconstructs a Log from a fully-ordered list of entries starting at index 1,
    /// used at node startup after WAL replay. The WAL's on-disk order already IS the
    /// log order (entries are appended in order, truncated in order), so this is
    /// just wrapping already-correct recovered data, not re-deriving anything.
    pub fn from_entries(entries: Vec<LogEntry>) -> Self {
        Self::from_parts(0, 0, entries)
    }

    /// Reconstructs a Log that begins after a snapshot: everything up to
    /// `base_index` (whose term was `base_term`) is gone, and `entries` continue
    /// from `base_index + 1`.
    pub fn from_parts(base_index: u64, base_term: Term, entries: Vec<LogEntry>) -> Self {
        debug_assert!(
            entries.first().is_none_or(|e| e.index == base_index + 1),
            "entries must continue straight after the snapshot point"
        );
        Self {
            base_index,
            base_term,
            stored: VecDeque::new(),
            memory_bytes: entries.iter().map(size_of).sum(),
            entries: entries.into_iter().map(Arc::new).collect(),
        }
    }

    /// Index of the last entry folded into the snapshot; 0 if the log was never compacted.
    pub fn base_index(&self) -> u64 {
        self.base_index
    }

    /// Term of the entry at `base_index`.
    pub fn base_term(&self) -> Term {
        self.base_term
    }

    /// Index of the first entry still held.
    pub fn first_index(&self) -> u64 {
        self.base_index + 1
    }

    /// How many entries are held (not the same as `last_index` once the log has been compacted).
    pub fn len(&self) -> usize {
        (self.last_index() - self.base_index) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How much memory the entries take that are not stored in a file.
    pub fn memory_bytes(&self) -> u64 {
        self.memory_bytes
    }

    /// The entries through here are stored in files; those after it are in memory.
    pub fn stored_through(&self) -> u64 {
        self.stored.back().map_or(self.base_index, Stored::last)
    }

    /// The oldest entries that are in memory, none after `through` and no more than fit in about
    /// `max_bytes`: to be written to a file for [`store`](Self::store).
    pub fn oldest_in_memory(&self, through: u64, max_bytes: u64) -> Vec<Arc<LogEntry>> {
        let mut size = 0;
        let entries = self.entries.iter().take_while(|entry| {
            size += size_of(entry);
            entry.index <= through && size <= max_bytes
        });
        entries.cloned().collect()
    }

    /// The entries from `first` through `last` have been written to a file: they are read from
    /// `source` from now on. They must be committed and applied, as [`get`](Self::get) no longer
    /// finds them. Returns them, because freeing them takes a while, or `None` if the log does
    /// not have `first` as its oldest entry in memory any more: then nothing has changed.
    pub fn store(
        &mut self,
        first: u64,
        last: u64,
        source: Arc<dyn StoredEntries>,
    ) -> Option<Vec<Arc<LogEntry>>> {
        if first != self.stored_through() + 1 || last < first || last > self.last_index() {
            return None;
        }
        let entries = self.take_from_memory(last);
        self.stored.push_back(Stored {
            first,
            entries: entries.iter().map(|e| (e.term, size_of(e))).collect(),
            source,
        });
        Some(entries)
    }

    /// Removes the entries through `index` from memory.
    fn take_from_memory(&mut self, index: u64) -> Vec<Arc<LogEntry>> {
        let count = self.entries.partition_point(|e| e.index <= index);
        let taken: Vec<_> = self.entries.drain(..count).collect();
        self.memory_bytes -= taken.iter().map(|e| size_of(e)).sum::<u64>();
        taken
    }

    /// The index and size of every entry.
    fn sizes(&self) -> impl DoubleEndedIterator<Item = (u64, u64)> + '_ {
        let stored = self.stored.iter().flat_map(|part| {
            let entries = part.entries.iter().enumerate();
            entries.map(|(i, (_, size))| (part.first + i as u64, *size))
        });
        stored
            .filter(|(index, _)| *index > self.base_index)
            .chain(self.entries.iter().map(|e| (e.index, size_of(e))))
    }

    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.stored_through())
    }

    pub fn last_term(&self) -> Term {
        self.term_at(self.last_index()).unwrap_or(self.base_term)
    }

    /// The entry at `index`, if it is still held in memory. Entries at or below `base_index`
    /// have been compacted away and are not available, nor are those stored in a file.
    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        let first = self.stored_through() + 1;
        self.entries
            .get(index.checked_sub(first)? as usize)
            .map(Arc::as_ref)
    }

    /// The term of the entry at `index`. Also answers for the snapshot's last entry,
    /// which is no longer held but whose term is remembered.
    pub fn term_at(&self, index: u64) -> Option<Term> {
        if index == 0 {
            return None;
        }
        if index == self.base_index {
            return Some(self.base_term);
        }
        if index > self.base_index && index <= self.stored_through() {
            let part = self.stored.iter().find(|part| index <= part.last())?;
            return Some(part.entries[(index - part.first) as usize].0);
        }
        self.get(index).map(|e| e.term)
    }

    /// Appends a new entry created locally by this node as leader.
    pub fn append(&mut self, term: Term, command: Vec<u8>) -> u64 {
        let index = self.last_index() + 1;
        let entry = LogEntry {
            term,
            index,
            command,
        };
        self.memory_bytes += size_of(&entry);
        self.entries.push(Arc::new(entry));
        index
    }

    /// Overwrites the log from `from_index` onward with `new_entries`, used when
    /// a Follower receives AppendEntries and must discard conflicting entries.
    /// Raft safety rule: never truncate entries that are already committed -
    /// callers must ensure `from_index > commit_index` before calling this. That
    /// also keeps it above the snapshot point, which is always committed.
    pub fn truncate_and_append(&mut self, from_index: u64, new_entries: Vec<LogEntry>) {
        assert!(
            from_index > self.stored_through(),
            "cannot truncate into a snapshot, nor what is committed"
        );
        let keep = (from_index - 1 - self.stored_through()) as usize;
        self.entries.truncate(keep);
        self.entries.extend(new_entries.into_iter().map(Arc::new));
        self.memory_bytes = self.entries.iter().map(|e| size_of(e)).sum();
    }

    /// Entries from `first` on, as many as fit in about `max_bytes` (counting each entry's
    /// command and a fixed allowance for the rest), but at least one if there is one, so that an
    /// entry larger than the limit still goes. A `max_bytes` of 0 gives none. Of entries that are
    /// stored in files, no more than those in one file.
    pub fn entries_from(&self, first: u64, max_bytes: usize) -> Vec<LogEntry> {
        if max_bytes == 0 || first <= self.base_index {
            return Vec::new();
        }
        if let Some(part) = self.stored.iter().find(|part| first <= part.last()) {
            let mut size = 0;
            let rest = &part.entries[(first - part.first) as usize..];
            let fits = rest.iter().take_while(|(_, bytes)| {
                size += bytes;
                size <= max_bytes as u64
            });
            return part.source.read(first, fits.count().max(1));
        }
        let start = (first - self.stored_through() - 1) as usize;
        let Some(rest) = self.entries.get(start..) else {
            return Vec::new();
        };
        let mut size = 0usize;
        let count = rest
            .iter()
            .take_while(|entry| {
                size += entry.command.len() + ENTRY_OVERHEAD_BYTES;
                size <= max_bytes
            })
            .count()
            .max(1)
            .min(rest.len());
        rest[..count].iter().map(|e| LogEntry::clone(e)).collect()
    }

    /// Whether the entries after `after` up to and including `through` that are still held
    /// take more than `max_bytes` (counted as in [`entries_from`](Self::entries_from)). Stops
    /// counting as soon as they do.
    pub fn holds_more_than(&self, after: u64, through: u64, max_bytes: u64) -> bool {
        let mut total = 0u64;
        self.sizes()
            .skip_while(|(index, _)| *index <= after)
            .take_while(|(index, _)| *index <= through)
            .any(|(_, size)| {
                total += size;
                total > max_bytes
            })
    }

    /// Where the log would have to start for its entries through `through` to take no more than
    /// `max_bytes`: the index of the last entry that does not fit.
    pub fn start_of_last_bytes(&self, through: u64, max_bytes: u64) -> u64 {
        let mut total = 0u64;
        self.sizes()
            .rev()
            .skip_while(|(index, _)| *index > through)
            .find(|(_, size)| {
                total += size;
                total > max_bytes
            })
            .map_or(self.base_index, |(index, _)| index)
    }

    /// Entries strictly after `after_index`, used by the leader to figure out
    /// what to send a follower whose `next_index` is behind. If `after_index` is
    /// below the snapshot point the entries in between are gone and the result has
    /// a gap; check `can_send_after` first. Entries stored in files are read into memory.
    pub fn entries_after(&self, after_index: u64) -> Vec<Arc<LogEntry>> {
        let after = after_index.max(self.base_index);
        let mut found = Vec::new();
        for part in self.stored.iter().filter(|part| part.last() > after) {
            let first = part.first.max(after + 1);
            let entries = part.source.read(first, (part.last() + 1 - first) as usize);
            found.extend(entries.into_iter().map(Arc::new));
        }
        found.extend(self.entries.iter().filter(|e| e.index > after).cloned());
        found
    }

    /// True if the leader still holds every entry after `after_index`, so it can
    /// send a follower that is caught up to that point the rest of the log. A
    /// follower further behind than the snapshot needs the snapshot itself.
    pub fn can_send_after(&self, after_index: u64) -> bool {
        after_index >= self.base_index
    }

    /// The log-matching check from the Raft paper (§5.3): does this log contain
    /// an entry at `prev_index` with term `prev_term`? Empty log + prev_index 0
    /// trivially matches (start of log). The snapshot's last entry matches by its
    /// remembered term.
    pub fn matches(&self, prev_index: u64, prev_term: Term) -> bool {
        if prev_index == 0 {
            return true;
        }
        self.term_at(prev_index) == Some(prev_term)
    }

    /// Discards every entry up to and including `index` after they have been
    /// captured in a snapshot. The caller must already have made that snapshot
    /// durable: once this returns, those entries exist nowhere else in memory.
    /// Does nothing if the log has already been compacted that far.
    pub fn compact_through(&mut self, index: u64) -> Result<(), BeyondLog> {
        if index <= self.base_index {
            return Ok(());
        }
        let Some(term) = self.term_at(index) else {
            return Err(BeyondLog {
                requested: index,
                last_index: self.last_index(),
            });
        };
        self.take_from_memory(index);
        self.stored.retain(|part| part.last() > index);
        self.base_index = index;
        self.base_term = term;
        Ok(())
    }

    /// Adopts a snapshot received from the leader whose last entry is
    /// (`index`, `term`). If this log already holds that entry the entries after it
    /// are still valid and are kept; otherwise the whole log is discarded
    /// (Raft paper §7, steps 6 and 7).
    pub fn install_snapshot_point(&mut self, index: u64, term: Term) -> SnapshotInstall {
        if index <= self.base_index {
            return SnapshotInstall::Ignored;
        }
        if index <= self.last_index() && self.term_at(index) == Some(term) {
            self.compact_through(index)
                .expect("the entry was just found in the log");
            return SnapshotInstall::KeptSuffix;
        }
        self.stored.clear();
        self.entries.clear();
        self.memory_bytes = 0;
        self.base_index = index;
        self.base_term = term;
        SnapshotInstall::ReplacedLog
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_the_log_holds_is_counted_from_where_it_starts_to_the_given_end() {
        let mut log = Log::new();
        for _ in 0..5 {
            log.append(1, vec![0; 76]); // 100 bytes each with the overhead
        }
        assert!(log.holds_more_than(0, 5, 499));
        assert!(!log.holds_more_than(0, 5, 500));
        assert!(log.holds_more_than(2, 4, 199));
        assert!(!log.holds_more_than(2, 4, 200), "entries 3 and 4 only");
        assert!(!log.holds_more_than(4, 4, 0));
        log.compact_through(3).unwrap();
        assert!(log.holds_more_than(1, 5, 199));
        assert!(!log.holds_more_than(1, 5, 200), "only 4 and 5 are left");
    }

    /// Entries kept for a test as if they were in a file.
    #[derive(Debug)]
    struct Kept(Vec<LogEntry>);

    impl StoredEntries for Kept {
        fn read(&self, first: u64, count: usize) -> Vec<LogEntry> {
            let start = (first - self.0[0].index) as usize;
            self.0[start..start + count].to_vec()
        }
    }

    fn store(log: &mut Log, through: u64) {
        let entries = log.oldest_in_memory(through, u64::MAX);
        let (first, last) = (entries[0].index, entries.last().unwrap().index);
        let kept = Kept(entries.iter().map(|e| LogEntry::clone(e)).collect());
        let gone = log.store(first, last, Arc::new(kept)).unwrap();
        assert_eq!(gone, entries);
    }

    #[test]
    fn a_log_that_is_partly_stored_answers_as_one_in_memory_does() {
        // Of different sizes and terms, stored in two parts, for every place it may start.
        let make = || {
            let mut log = Log::new();
            for i in 1..=12u64 {
                log.append(1 + i / 4, vec![i as u8; (i % 5) as usize * 10]);
            }
            log
        };
        for base in 0..=12 {
            let (mut plain, mut stored) = (make(), make());
            store(&mut stored, 4);
            store(&mut stored, 9);
            plain.compact_through(base).unwrap();
            stored.compact_through(base).unwrap();
            assert_eq!(stored.stored_through(), base.max(9));
            assert_eq!(
                stored.memory_bytes(),
                stored.entries.iter().map(|e| size_of(e)).sum::<u64>()
            );
            for change in 0..2 {
                if change == 1 {
                    for log in [&mut plain, &mut stored] {
                        let from = log.last_index().max(base + 1).max(10);
                        let new = |index| LogEntry {
                            term: 9,
                            index,
                            command: vec![7; 30],
                        };
                        log.truncate_and_append(from, vec![new(from), new(from + 1)]);
                        log.append(9, vec![8]);
                    }
                }
                assert_eq!(plain.len(), stored.len());
                assert_eq!(plain.is_empty(), stored.is_empty());
                assert_eq!(plain.last_index(), stored.last_index());
                assert_eq!(plain.last_term(), stored.last_term());
                for i in 0..=16 {
                    assert_eq!(plain.term_at(i), stored.term_at(i), "{base} {i}");
                    assert_eq!(plain.entries_after(i), stored.entries_after(i));
                    let in_memory = plain.get(i).filter(|_| i > 9);
                    assert_eq!(stored.get(i), in_memory);
                    for bytes in [0, 1, 60, 150, 1000] {
                        assert_eq!(
                            plain.start_of_last_bytes(i, bytes),
                            stored.start_of_last_bytes(i, bytes)
                        );
                        for through in 0..=16 {
                            assert_eq!(
                                plain.holds_more_than(i, through, bytes),
                                stored.holds_more_than(i, through, bytes)
                            );
                        }
                        // Up to the end of a part, it is the same.
                        let mut expected = plain.entries_from(i, bytes as usize);
                        let part_ends = [4, 9].into_iter().find(|end| i <= *end);
                        expected.retain(|e| part_ends.is_none_or(|end| e.index <= end));
                        assert_eq!(stored.entries_from(i, bytes as usize), expected);
                    }
                }
            }
            assert_eq!(
                plain.install_snapshot_point(20, 9),
                stored.install_snapshot_point(20, 9)
            );
            assert!(stored.is_empty() && stored.memory_bytes() == 0);
            assert_eq!(stored.append(9, vec![]), 21);
        }
    }

    #[test]
    fn only_what_is_oldest_in_memory_can_be_stored() {
        let mut log = log_of(6);
        let source = || Arc::new(Kept(Vec::new()));
        assert!(log.store(2, 3, source()).is_none(), "not the oldest");
        assert!(log.store(1, 7, source()).is_none(), "not all there");
        assert!(log.store(1, 0, source()).is_none(), "nothing");
        log.compact_through(2).unwrap();
        assert!(log.store(1, 3, source()).is_none(), "compacted meanwhile");
        assert_eq!(log.len(), 4);
        assert_eq!(log.oldest_in_memory(5, u64::MAX).len(), 3);
        let one = (2 + ENTRY_OVERHEAD_BYTES) as u64;
        assert_eq!(log.oldest_in_memory(6, 2 * one).len(), 2);
        assert_eq!(log.memory_bytes(), 4 * one);
    }

    fn log_of(n: u64) -> Log {
        let mut log = Log::new();
        for i in 1..=n {
            log.append(if i <= 3 { 1 } else { 2 }, format!("c{i}").into_bytes());
        }
        log
    }

    #[test]
    fn an_uncompacted_log_behaves_as_before() {
        let log = log_of(5);
        assert_eq!((log.base_index(), log.first_index()), (0, 1));
        assert_eq!((log.last_index(), log.last_term()), (5, 2));
        assert_eq!(log.get(1).unwrap().command, b"c1".to_vec());
        assert!(log.get(0).is_none());
        assert_eq!(log.term_at(0), None);
        assert!(log.matches(0, 0));
    }

    #[test]
    fn compaction_discards_the_prefix_and_remembers_its_end() {
        let mut log = log_of(6);
        log.compact_through(4).unwrap();
        assert_eq!((log.base_index(), log.base_term()), (4, 2));
        assert_eq!(log.first_index(), 5);
        assert_eq!(log.len(), 2);
        assert_eq!(log.last_index(), 6);
        assert!(log.get(4).is_none(), "compacted entries are gone");
        assert!(log.get(1).is_none());
        assert_eq!(log.get(5).unwrap().command, b"c5".to_vec());
    }

    #[test]
    fn the_snapshot_point_still_answers_for_its_term_and_for_matching() {
        let mut log = log_of(6);
        log.compact_through(3).unwrap();
        assert_eq!(
            log.term_at(3),
            Some(1),
            "the snapshot's last entry keeps its term"
        );
        assert_eq!(log.term_at(2), None, "earlier entries do not");
        assert!(log.matches(3, 1));
        assert!(!log.matches(3, 2));
    }

    #[test]
    fn a_fully_compacted_log_reports_the_snapshot_as_its_end() {
        let mut log = log_of(4);
        log.compact_through(4).unwrap();
        assert!(log.is_empty());
        assert_eq!((log.last_index(), log.last_term()), (4, 2));
        assert_eq!(
            log.append(3, b"next".to_vec()),
            5,
            "numbering continues after the snapshot"
        );
        assert_eq!(log.get(5).unwrap().term, 3);
    }

    #[test]
    fn compacting_twice_or_backwards_is_harmless() {
        let mut log = log_of(6);
        log.compact_through(4).unwrap();
        log.compact_through(2).unwrap();
        assert_eq!(log.base_index(), 4);
        log.compact_through(4).unwrap();
        assert_eq!(log.len(), 2);
        log.compact_through(6).unwrap();
        assert_eq!(log.base_index(), 6);
    }

    #[test]
    fn compacting_past_the_end_of_the_log_is_an_error_and_changes_nothing() {
        let mut log = log_of(3);
        assert_eq!(
            log.compact_through(9),
            Err(BeyondLog {
                requested: 9,
                last_index: 3
            })
        );
        assert_eq!(log.base_index(), 0);
        assert_eq!(log.len(), 3);
    }

    #[test]
    fn truncation_and_append_work_above_the_snapshot_point() {
        let mut log = log_of(6);
        log.compact_through(3).unwrap();
        let replacement = vec![LogEntry {
            term: 5,
            index: 5,
            command: b"new".to_vec(),
        }];
        log.truncate_and_append(5, replacement);
        assert_eq!(log.last_index(), 5);
        assert_eq!(log.get(4).unwrap().command, b"c4".to_vec());
        assert_eq!(log.get(5).unwrap().term, 5);
        assert_eq!(log.len(), 2);
    }

    #[test]
    fn entries_after_and_can_send_after_respect_the_snapshot() {
        let mut log = log_of(6);
        log.compact_through(4).unwrap();
        assert_eq!(log.entries_after(4).len(), 2);
        assert!(log.can_send_after(4));
        assert!(log.can_send_after(5));
        assert!(
            !log.can_send_after(3),
            "entry 4 is gone: that follower needs the snapshot"
        );
    }

    #[test]
    fn a_log_rebuilt_from_parts_continues_after_the_snapshot() {
        let tail = vec![
            LogEntry {
                term: 2,
                index: 8,
                command: b"x".to_vec(),
            },
            LogEntry {
                term: 2,
                index: 9,
                command: b"y".to_vec(),
            },
        ];
        let log = Log::from_parts(7, 2, tail);
        assert_eq!(
            (log.base_index(), log.last_index(), log.last_term()),
            (7, 9, 2)
        );
        assert_eq!(log.get(8).unwrap().command, b"x".to_vec());
        assert!(log.matches(7, 2));
    }

    #[test]
    fn installing_a_snapshot_the_log_already_holds_keeps_the_entries_after_it() {
        let mut log = log_of(6);
        assert_eq!(
            log.install_snapshot_point(4, 2),
            SnapshotInstall::KeptSuffix
        );
        assert_eq!((log.base_index(), log.last_index()), (4, 6));
        assert_eq!(log.len(), 2);
    }

    #[test]
    fn installing_a_snapshot_that_disagrees_with_the_log_discards_it_all() {
        let mut log = log_of(6);
        // Same index, different term: this log's entry 4 is not the snapshot's.
        assert_eq!(
            log.install_snapshot_point(4, 9),
            SnapshotInstall::ReplacedLog
        );
        assert!(log.is_empty());
        assert_eq!(
            (log.base_index(), log.base_term(), log.last_index()),
            (4, 9, 4)
        );
    }

    #[test]
    fn installing_a_snapshot_beyond_the_log_replaces_it() {
        let mut log = log_of(3);
        assert_eq!(
            log.install_snapshot_point(10, 4),
            SnapshotInstall::ReplacedLog
        );
        assert_eq!(
            (log.base_index(), log.last_index(), log.last_term()),
            (10, 10, 4)
        );
    }

    #[test]
    fn installing_an_older_snapshot_than_the_log_starts_at_is_ignored() {
        let mut log = log_of(6);
        log.compact_through(5).unwrap();
        assert_eq!(log.install_snapshot_point(3, 1), SnapshotInstall::Ignored);
        assert_eq!(log.base_index(), 5);
    }
}
