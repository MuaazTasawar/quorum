use crate::checksum::crc32;
use crate::hard_state::sync_parent_dir;
use raft_core::LogEntry;
use std::borrow::Borrow;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// The format this build writes. Version 1 is the original headerless format, which is
/// still read (and rewritten as this version the first time the WAL is opened).
pub const WAL_FORMAT_VERSION: u32 = 2;

/// Every version-2 file starts with these 8 bytes: a magic number, then the version.
/// A version-1 file starts with a record length instead; read as a length, "QWAL" is
/// about 1.2 GB, far larger than any record (a value is at most 16 MiB), so the two
/// cannot be confused.
const MAGIC: &[u8; 4] = b"QWAL";
const HEADER_LEN: usize = 8;

pub(crate) fn header() -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[..4].copy_from_slice(MAGIC);
    header[4..].copy_from_slice(&WAL_FORMAT_VERSION.to_le_bytes());
    header
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("encode/decode error: {0}")]
    Codec(#[from] bincode::Error),
    #[error("corrupt WAL: unexpected end of file mid-record")]
    Truncated,
    #[error(
        "corrupt WAL: the record at byte {offset} fails its checksum ({}); the file has been \
         left as it is. The entries from there on cannot be trusted: replace this node (remove \
         it from the cluster and add a new one) or restore its data directory from a backup",
        describe_previous(*.after_index)
    )]
    Checksum {
        /// Where the damaged record starts in the file.
        offset: u64,
        /// The index of the last entry before it that was read intact.
        after_index: Option<u64>,
    },
    #[error(
        "the WAL is in format version {0}, which this build cannot read (it reads versions 1 \
         to {WAL_FORMAT_VERSION}); run the build that wrote it or a newer one"
    )]
    UnsupportedVersion(u32),
    /// No header, and not a file from before there was one either.
    #[error(
        "corrupt WAL: what is at byte {0} is neither a header nor a record; the file has been left \
         as it is. Replace this node (remove it from the cluster and add a new one) or restore its \
         data directory from a backup"
    )]
    Unrecognised(u64),
    /// The new file is in place, but a power cut could still bring the old one back, without
    /// anything appended from now on. Nothing may be acknowledged after this.
    #[error("the replaced log file may not survive a power cut: {0}")]
    ReplacementNotDurable(std::io::Error),
}

fn describe_previous(after_index: Option<u64>) -> String {
    match after_index {
        Some(index) => format!("it follows the entry at index {index}"),
        None => "it is the first record".to_string(),
    }
}

/// How a WAL file on disk is laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFormat {
    /// Version 1: `[length][entry]` records, no header, no checksums.
    Legacy,
    /// Version 2: a header, then `[length][CRC of the length][CRC of the entry][entry]`
    /// records.
    Checksummed,
}

/// What `Wal::recover` found on disk.
#[derive(Debug)]
pub struct WalRecovery {
    /// Every complete record, in order, except those that were not asked for.
    pub entries: Vec<LogEntry>,
    /// How many of those there were (see [`Wal::recover_after`]).
    pub skipped: u64,
    /// Bytes of an incomplete record at the very end of the file that were cut
    /// off. Non-zero means the process died in the middle of a write that was
    /// never acknowledged (see `Wal::recover`).
    pub discarded_bytes: u64,
    /// The layout the file was found in. A legacy file is rewritten in the current
    /// format by the next `Wal::open`.
    pub format: WalFormat,
}

/// Write-ahead log: every log entry is durably fsync'd here BEFORE a leader
/// counts it toward a majority, and before a follower acknowledges AppendEntries.
/// This is the mechanism that makes Raft's "committed entries are never lost"
/// guarantee actually true on real disks, not just in the in-memory model.
pub struct Wal {
    file: File,
    path: PathBuf,
    /// How many times this handle has forced data to disk. One batch of entries
    /// costs one sync however many entries it holds; the count is how that is
    /// observed and tested.
    sync_count: u64,
    /// The file is empty: the header goes out with the first batch, in the same write
    /// and the same fsync.
    needs_header: bool,
    /// How many times the whole file has been replaced. A new file written elsewhere in the
    /// meantime is only good for the log it was written from.
    generation: u64,
}

/// Bytes in front of every version-2 record: the length and the two checksums.
const FRAME_LEN: usize = 12;

/// On-disk record framing (version 2), all little-endian:
/// `[u32 length][u32 CRC-32 of the length][u32 CRC-32 of the entry][bincode LogEntry]`.
///
/// The length lets a reader find where each record ends without delimiters that could
/// collide with binary data. The entry's checksum catches a record that is complete but
/// damaged (a flipped bit, a bad sector). The length has a checksum of its own because a
/// damaged length is the one damage that could otherwise pass for a crash: pointing past
/// the end of the file, it would look like a record whose write was cut short, and
/// recovery would cut off every record after it, acknowledged ones included. With its own
/// check, a length that runs past the end really is the last, unfinished write.
pub(crate) fn encode_record(entry: &LogEntry, out: &mut Vec<u8>) -> Result<(), WalError> {
    let encoded = bincode::serialize(entry)?;
    let len = (encoded.len() as u32).to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc32(&len).to_le_bytes());
    out.extend_from_slice(&crc32(&encoded).to_le_bytes());
    out.extend_from_slice(&encoded);
    Ok(())
}

/// The whole file in the current format: header, then every entry.
fn encode_file(entries: &[impl Borrow<LogEntry>]) -> Result<Vec<u8>, WalError> {
    let mut buffer = header().to_vec();
    for entry in entries.iter().map(Borrow::borrow) {
        encode_record(entry, &mut buffer)?;
    }
    Ok(buffer)
}

/// The records found in a file.
struct Parsed {
    entries: Vec<LogEntry>,
    /// How many were left out because they were not asked for.
    skipped: u64,
    /// How many bytes the header and the complete records occupy; anything after that is
    /// an incomplete record at the end of the data (a torn write).
    valid_len: u64,
    format: WalFormat,
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

/// The unit a disk writes whole. Data that never reached the disk reads back as zeros
/// from one of these boundaries to the end of the file.
const SECTOR: usize = 512;

/// Whether the bytes of the file from `start` on look like the end of a write that never reached the
/// disk: all zeros, or zeros from a sector boundary inside them to the end of the file.
/// That is what a file system leaves when a crash comes after the file grew but before
/// all of its data was written. A flipped bit or a bad sector in data that WAS written
/// does not look like this.
fn unwritten_tail(file: &mut (impl Read + Seek), len: u64, start: u64) -> std::io::Result<bool> {
    // If these are all zero, the zeros begin before the last boundary.
    let from = len.saturating_sub(2 * SECTOR as u64).max(start);
    let mut end = Vec::new();
    file.seek(SeekFrom::Start(from))?;
    file.take(len - from).read_to_end(&mut end)?;
    Ok(match end.iter().rposition(|&b| b != 0) {
        Some(last) => (from + last as u64 + 1).next_multiple_of(SECTOR as u64) < len,
        None => true,
    })
}

/// Parses as many complete records as the file holds, in whichever format they are in. Entries
/// with an index up to `after` are checked and counted, but not kept: a log can be much larger than
/// what is still needed of it, and than what fits in memory.
///
/// Only the end of the LAST write counts as torn: a record cut short by the end of the
/// file, or, in the current format, a record that fails a check where the rest of the
/// file was never written (see `unwritten_tail`). Anything else that is complete but
/// wrong (a checksum that does not match, an entry that does not decode) is real
/// corruption and is returned as an error, never skipped: a damaged record may hold an
/// entry that was acknowledged.
fn parse_records(file: &mut (impl Read + Seek), after: u64) -> Result<Parsed, WalError> {
    let len = file.seek(SeekFrom::End(0))?;
    file.seek(SeekFrom::Start(0))?;
    let mut start = vec![0; HEADER_LEN.min(len as usize)];
    file.read_exact(&mut start)?;
    if start.len() < HEADER_LEN && header().starts_with(&start) {
        // Empty, or the very first write was cut off inside the header: nothing was ever stored.
        return Ok(Parsed {
            entries: Vec::new(),
            skipped: 0,
            valid_len: 0,
            format: WalFormat::Checksummed,
        });
    }
    if start.len() == HEADER_LEN && &start[..4] == MAGIC {
        let version = read_u32(&start[4..]);
        if version != WAL_FORMAT_VERSION {
            return Err(WalError::UnsupportedVersion(version));
        }
        return parse_checksummed(file, len, after);
    }
    file.read_to_end(&mut start)?;
    let mut parsed = parse_legacy(&start)?;
    let before = parsed.entries.len();
    parsed.entries.retain(|e| e.index > after);
    parsed.skipped = (before - parsed.entries.len()) as u64;
    Ok(parsed)
}

/// The file is positioned behind the header.
fn parse_checksummed(
    file: &mut (impl Read + Seek),
    len: u64,
    after: u64,
) -> Result<Parsed, WalError> {
    let mut entries: Vec<LogEntry> = Vec::new();
    let (mut skipped, mut after_index) = (0, None);
    let mut offset = HEADER_LEN as u64;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut frame = [0; FRAME_LEN];
    let mut payload = Vec::new();

    // Ends early at a last write that was cut short, which was never acknowledged.
    while len - offset >= FRAME_LEN as u64 {
        reader.read_exact(&mut frame)?;
        let mut intact = crc32(&frame[..4]) == read_u32(&frame[4..]);
        let size = u64::from(read_u32(&frame));
        if intact {
            if len - offset - (FRAME_LEN as u64) < size {
                break; // a sound length, but the entry runs past the end
            }
            payload.resize(size as usize, 0);
            reader.read_exact(&mut payload)?;
            intact = crc32(&payload) == read_u32(&frame[8..]);
        }
        if !intact {
            if unwritten_tail(reader.get_mut(), len, offset)? {
                break;
            }
            return Err(WalError::Checksum {
                offset,
                after_index,
            });
        }
        let entry: LogEntry = bincode::deserialize(&payload)?;
        after_index = Some(entry.index);
        if entry.index > after {
            entries.push(entry);
        } else {
            skipped += 1;
        }
        offset += FRAME_LEN as u64 + size;
    }
    Ok(Parsed {
        entries,
        skipped,
        valid_len: offset,
        format: WalFormat::Checksummed,
    })
}

/// The entry in the record that `bytes`, from place `offset` of some file, begin with, and the
/// length of the record.
pub(crate) fn read_record(bytes: &[u8], offset: u64) -> Result<(LogEntry, usize), WalError> {
    let damaged = WalError::Checksum {
        offset,
        after_index: None,
    };
    if bytes.len() < FRAME_LEN || crc32(&bytes[..4]) != read_u32(&bytes[4..]) {
        return Err(damaged);
    }
    let end = FRAME_LEN + read_u32(bytes) as usize;
    match bytes.get(FRAME_LEN..end) {
        Some(payload) if crc32(payload) == read_u32(&bytes[8..]) => {
            Ok((bincode::deserialize(payload)?, end))
        }
        _ => Err(damaged),
    }
}

/// No record of the legacy format was longer: entries had to fit in one message between nodes.
const MAX_LEGACY_RECORD: usize = 64 * 1024 * 1024;

/// A length beyond `MAX_LEGACY_RECORD` is damage, not a write cut short. That matters most at
/// the start of the file: a current file with one flipped bit in its magic number ends up here,
/// and taking the magic number for the length of an unfinished record would discard the whole log.
fn parse_legacy(bytes: &[u8]) -> Result<Parsed, WalError> {
    let mut entries = Vec::new();
    let mut offset = 0usize;

    while offset < bytes.len() {
        let remaining = &bytes[offset..];
        if remaining.len() < 4 {
            break; // not even a whole length prefix
        }
        let len = read_u32(remaining) as usize;
        if len > MAX_LEGACY_RECORD {
            return Err(WalError::Unrecognised(offset as u64));
        }
        if remaining.len() - 4 < len {
            break; // the payload runs past the end of the file
        }
        entries.push(bincode::deserialize(&remaining[4..4 + len])?);
        offset += 4 + len;
    }
    Ok(Parsed {
        entries,
        skipped: 0,
        valid_len: offset as u64,
        format: WalFormat::Legacy,
    })
}

/// Writes a complete file in the current format next to `path`, durably, to be renamed over
/// it. The rename is atomic on the same file system, so a crash leaves either the old file or
/// the new one, never a half-written WAL.
fn write_replacement(
    path: &Path,
    entries: &[impl Borrow<LogEntry>],
) -> Result<(File, PathBuf), WalError> {
    let tmp_path = path.with_extension("wal.tmp");
    match std::fs::remove_file(&tmp_path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let mut file = open_for_append(&tmp_path)?;
    file.write_all(&encode_file(entries)?)?;
    file.sync_all()?;
    Ok((file, tmp_path))
}

fn open_for_append(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)
}

impl Wal {
    /// Opens (creating if absent) the WAL file in append mode.
    ///
    /// A file in the legacy format is first rewritten in the current one, so every
    /// record appended from now on carries a checksum. Call `recover` before this:
    /// `open` reads strictly and refuses a file with a torn tail.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = open_for_append(&path)?;
        let len = file.metadata()?.len();
        let mut legacy = None;

        if len > 0 {
            let mut start = [0u8; HEADER_LEN];
            let read = file.read(&mut start)?;
            let looks_current = read >= 4 && &start[..4] == MAGIC;
            if !looks_current {
                legacy = Some(Self::replay(&path)?);
            } else if read == HEADER_LEN {
                let version = read_u32(&start[4..]);
                if version != WAL_FORMAT_VERSION {
                    return Err(WalError::UnsupportedVersion(version));
                }
            } else {
                return Err(WalError::Truncated);
            }
        }
        let needs_header = file.metadata()?.len() == 0;
        let mut wal = Self {
            file,
            path,
            sync_count: 0,
            needs_header,
            generation: 0,
        };
        if let Some(entries) = legacy {
            wal.replace_with(&entries)?;
            wal.sync_count = 0; // it counts what the node writes
            tracing::info!(
                path = %wal.path.display(),
                entries = entries.len(),
                "rewrote the WAL in format version {WAL_FORMAT_VERSION} (checksummed records)"
            );
        }
        Ok(wal)
    }

    /// Appends one entry and fsyncs before returning. The fsync is the whole
    /// point - without it, entries could be "committed" from Raft's perspective
    /// but live only in the OS page cache, and a power loss would silently lose
    /// data a client was told was safely replicated.
    pub fn append(&mut self, entry: &LogEntry) -> Result<(), WalError> {
        self.append_batch(std::slice::from_ref(entry))
    }

    /// Appends several entries with ONE write and ONE fsync (group commit).
    ///
    /// The fsync dominates the cost of a durable write, and it costs the same
    /// whether it covers one record or a hundred, so entries that arrive together
    /// should share it. The guarantee is unchanged: nothing in the batch is
    /// acknowledged until this returns, and by then all of it is on disk. If the
    /// process dies part-way through, the unfinished tail is dropped on recovery
    /// (see `recover`), which is safe because none of it was ever acknowledged.
    pub fn append_batch(&mut self, entries: &[impl Borrow<LogEntry>]) -> Result<(), WalError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut buffer = Vec::new();
        if self.needs_header {
            buffer.extend_from_slice(&header());
        }
        for entry in entries.iter().map(Borrow::borrow) {
            encode_record(entry, &mut buffer)?;
        }
        self.file.write_all(&buffer)?;
        self.file.sync_all()?;
        self.sync_count += 1;
        self.needs_header = false;
        Ok(())
    }

    /// Number of fsyncs this handle has performed.
    pub fn sync_count(&self) -> u64 {
        self.sync_count
    }

    /// Reads every record from the start of the file, in order, reconstructing
    /// the log as it stood at the last successful write. Strict: an incomplete
    /// record at the end is an error (`Truncated`). Use `recover` at startup.
    pub fn replay(path: impl AsRef<Path>) -> Result<Vec<LogEntry>, WalError> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let mut file = File::open(path)?;
        let parsed = parse_records(&mut file, 0)?;
        if parsed.valid_len < file.metadata()?.len() {
            return Err(WalError::Truncated);
        }
        Ok(parsed.entries)
    }

    /// Startup recovery: like `replay`, but a torn write at the END of the file is
    /// repaired instead of being fatal.
    ///
    /// If the process was killed in the middle of appending, the file can end with
    /// part of a record. That write never finished its fsync, so no client was told
    /// it succeeded and no peer was told it was stored; dropping it loses nothing
    /// that was ever promised. Refusing to start instead would turn an ordinary
    /// crash into an outage. The partial tail is cut off the file and the number of
    /// bytes removed is reported.
    ///
    /// This applies only to an incomplete final record (or a tail of zero bytes). A
    /// complete record whose checksum does not match, or that fails to decode, is
    /// corruption: recovery fails and the file is left untouched.
    pub fn recover(path: impl AsRef<Path>) -> Result<WalRecovery, WalError> {
        Self::recover_after(path, 0)
    }

    /// The same, but returns only the entries after index `after`. The others are checked all the
    /// same, but never all in memory.
    pub fn recover_after(path: impl AsRef<Path>, after: u64) -> Result<WalRecovery, WalError> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(WalRecovery {
                entries: Vec::new(),
                skipped: 0,
                discarded_bytes: 0,
                format: WalFormat::Checksummed,
            });
        }
        let mut file = File::open(path)?;
        let Parsed {
            entries,
            skipped,
            valid_len,
            format,
        } = parse_records(&mut file, after)?;
        let discarded_bytes = file.metadata()?.len() - valid_len;
        drop(file);

        if discarded_bytes > 0 {
            let file = OpenOptions::new().write(true).open(path)?;
            file.set_len(valid_len)?;
            file.sync_all()?;
        }
        Ok(WalRecovery {
            entries,
            skipped,
            discarded_bytes,
            format,
        })
    }

    /// Rewrites the WAL keeping only entries with index < `from_index`, used when
    /// a follower must discard conflicting entries after AppendEntries detects a
    /// log mismatch. WAL is append-only on disk, so "truncating" means: read
    /// everything back, filter, write to a temp file, then atomically rename over
    /// the original. The rename is atomic on the same filesystem, so a crash
    /// mid-rewrite leaves either the old file or the new one intact - never a
    /// half-written, corrupt WAL.
    pub fn truncate_from(&mut self, from_index: u64) -> Result<(), WalError> {
        self.rewrite_keeping(|entry| entry.index < from_index)
    }

    /// Log compaction: durably discards every entry with index <= `index`, which a
    /// snapshot has already captured. The caller MUST have made that snapshot
    /// durable first; once this returns the entries exist nowhere on disk. The
    /// file then starts at `index + 1` (or is empty). Safe to repeat, and safe to
    /// crash in the middle of, for the same atomic-rename reason as `truncate_from`.
    pub fn compact_through(&mut self, index: u64) -> Result<(), WalError> {
        self.rewrite_keeping(|entry| entry.index > index)
    }

    fn rewrite_keeping(&mut self, keep: impl Fn(&LogEntry) -> bool) -> Result<(), WalError> {
        let kept: Vec<LogEntry> = Self::replay(&self.path)?
            .into_iter()
            .filter(|e| keep(e))
            .collect();
        self.replace_with(&kept)
    }

    /// Atomically replaces everything in the log by `entries`. Costs in proportion to those, not
    /// to what the file holds now, which is never read.
    pub fn replace_with(&mut self, entries: &[impl Borrow<LogEntry>]) -> Result<(), WalError> {
        let (file, tmp_path) = write_replacement(&self.path, entries)?;
        self.swap_in(file, &tmp_path)
    }

    /// Makes `file`, a complete and durable log at `tmp_path` opened for appending, the log.
    /// An error other than [`WalError::ReplacementNotDurable`] means nothing has changed.
    pub(crate) fn swap_in(&mut self, file: File, tmp_path: &Path) -> Result<(), WalError> {
        std::fs::rename(tmp_path, &self.path)?;
        // From here on this is the log, whatever happens next: anything still appended to the
        // old file would be gone with the next restart. So the handle at hand is used, not a new
        // one that might fail to open.
        self.file = file;
        self.sync_count += 1;
        self.needs_header = false;
        self.generation += 1;
        sync_parent_dir(&self.path).map_err(WalError::ReplacementNotDurable)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let n = COUNTER.fetch_add(1, Ordering::SeqCst);
            let dir = std::env::temp_dir().join(format!("quorum-wal-{nanos}-{n}"));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn wal(&self) -> PathBuf {
            self.0.join("wal.log")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn entry(term: u64, index: u64, command: &str) -> LogEntry {
        LogEntry {
            term,
            index,
            command: command.as_bytes().to_vec(),
        }
    }

    fn entries(count: u64) -> Vec<LogEntry> {
        (1..=count)
            .map(|i| entry(1, i, &format!("cmd-{i}")))
            .collect()
    }

    /// A record in the current framing around arbitrary payload bytes.
    fn record_with_good_checksum(payload: &[u8]) -> Vec<u8> {
        let len = (payload.len() as u32).to_le_bytes();
        let mut out = len.to_vec();
        out.extend_from_slice(&crc32(&len).to_le_bytes());
        out.extend_from_slice(&crc32(payload).to_le_bytes());
        out.extend_from_slice(payload);
        out
    }

    /// A whole file in the version-1 layout: no header, `[length][entry]` records.
    fn legacy_file(entries: &[LogEntry]) -> Vec<u8> {
        let mut out = Vec::new();
        for entry in entries {
            let encoded = bincode::serialize(entry).unwrap();
            out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
            out.extend_from_slice(&encoded);
        }
        out
    }

    /// The byte offsets at which each record of a current-format file starts.
    fn record_offsets(bytes: &[u8]) -> Vec<usize> {
        let mut offsets = Vec::new();
        let mut offset = HEADER_LEN;
        while offset < bytes.len() {
            offsets.push(offset);
            offset += FRAME_LEN + read_u32(&bytes[offset..]) as usize;
        }
        offsets
    }

    #[test]
    fn a_batch_round_trips_in_order() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(5)).unwrap();

        let replayed = Wal::replay(dir.wal()).unwrap();
        assert_eq!(replayed.len(), 5);
        assert_eq!(replayed[4].command, b"cmd-5".to_vec());
        assert_eq!(replayed[0].index, 1);
    }

    #[test]
    fn entries_that_are_not_needed_are_checked_and_counted_but_not_returned() {
        let dir = TestDir::new();
        Wal::open(dir.wal())
            .unwrap()
            .append_batch(&entries(10))
            .unwrap();
        let recovery = Wal::recover_after(dir.wal(), 7).unwrap();
        assert_eq!(recovery.skipped, 7);
        assert_eq!(recovery.entries, entries(10)[7..]);
        std::fs::write(dir.0.join("old"), legacy_file(&entries(10))).unwrap();
        let recovery = Wal::recover_after(dir.0.join("old"), 7).unwrap();
        assert_eq!((recovery.skipped, recovery.entries.len()), (7, 3));

        let mut bytes = std::fs::read(dir.wal()).unwrap();
        let place = record_offsets(&bytes)[2] + FRAME_LEN + 3;
        bytes[place] ^= 1;
        std::fs::write(dir.wal(), bytes).unwrap();
        assert!(matches!(
            Wal::recover_after(dir.wal(), 7),
            Err(WalError::Checksum {
                after_index: Some(2),
                ..
            })
        ));
    }

    #[test]
    fn a_long_end_that_was_never_written_is_told_from_damage() {
        let dir = TestDir::new();
        let large = LogEntry {
            command: vec![1; 300_000],
            ..entry(1, 3, "")
        };
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        wal.append(&large).unwrap();
        drop(wal);
        let whole = std::fs::read(dir.wal()).unwrap();
        for zeros_from in [1024, 100_096, 299_008] {
            let mut bytes = whole.clone();
            bytes[zeros_from..].fill(0);
            std::fs::write(dir.wal(), &bytes).unwrap();
            assert_eq!(Wal::recover(dir.wal()).unwrap().entries.len(), 2);

            // With anything after the zeros it is no write that was cut short.
            *bytes.last_mut().unwrap() = 1;
            std::fs::write(dir.wal(), &bytes).unwrap();
            assert!(Wal::recover(dir.wal()).is_err());
        }
    }

    #[test]
    fn a_batch_costs_one_sync_however_many_entries_it_holds() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(100)).unwrap();
        assert_eq!(wal.sync_count(), 1, "100 entries must share a single fsync");
    }

    #[test]
    fn appending_one_at_a_time_costs_a_sync_each() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        for e in entries(5) {
            wal.append(&e).unwrap();
        }
        assert_eq!(wal.sync_count(), 5);
    }

    #[test]
    fn an_empty_batch_writes_and_syncs_nothing() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(crate::persistence::NO_ENTRIES).unwrap();
        assert_eq!(wal.sync_count(), 0);
        assert!(Wal::replay(dir.wal()).unwrap().is_empty());
    }

    #[test]
    fn batched_and_single_appends_produce_identical_files() {
        let single = TestDir::new();
        let batched = TestDir::new();
        let mut a = Wal::open(single.wal()).unwrap();
        for e in entries(6) {
            a.append(&e).unwrap();
        }
        let mut b = Wal::open(batched.wal()).unwrap();
        b.append_batch(&entries(6)).unwrap();

        assert_eq!(
            std::fs::read(single.wal()).unwrap(),
            std::fs::read(batched.wal()).unwrap()
        );
    }

    #[test]
    fn strict_replay_still_rejects_an_incomplete_final_record() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        let mut file = OpenOptions::new().append(true).open(dir.wal()).unwrap();
        file.write_all(&[9, 0]).unwrap(); // two stray bytes: half a length prefix

        assert!(matches!(Wal::replay(dir.wal()), Err(WalError::Truncated)));
    }

    #[test]
    fn recovery_drops_half_a_length_prefix_and_cuts_it_off_the_file() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(3)).unwrap();
        let good_len = std::fs::metadata(dir.wal()).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(dir.wal())
            .unwrap()
            .write_all(&[9, 0])
            .unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();

        assert_eq!(recovery.entries.len(), 3);
        assert_eq!(recovery.discarded_bytes, 2);
        assert_eq!(
            std::fs::metadata(dir.wal()).unwrap().len(),
            good_len,
            "file must be cut back"
        );
        // And it is now a clean WAL again.
        assert_eq!(Wal::replay(dir.wal()).unwrap().len(), 3);
    }

    #[test]
    fn recovery_drops_a_record_whose_payload_was_cut_short() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        let good_len = std::fs::metadata(dir.wal()).unwrap().len();

        // A third record whose frame arrived but only 2 bytes of its entry.
        let mut record = Vec::new();
        encode_record(&entry(1, 3, "a command of some length"), &mut record).unwrap();
        let torn = &record[..FRAME_LEN + 2];
        OpenOptions::new()
            .append(true)
            .open(dir.wal())
            .unwrap()
            .write_all(torn)
            .unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();

        assert_eq!(recovery.entries.len(), 2);
        assert_eq!(recovery.discarded_bytes, torn.len() as u64);
        assert_eq!(std::fs::metadata(dir.wal()).unwrap().len(), good_len);
    }

    #[test]
    fn recovery_of_a_clean_wal_changes_nothing() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(4)).unwrap();
        let before = std::fs::read(dir.wal()).unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();

        assert_eq!(recovery.entries.len(), 4);
        assert_eq!(recovery.discarded_bytes, 0);
        assert_eq!(std::fs::read(dir.wal()).unwrap(), before);
    }

    #[test]
    fn a_missing_wal_recovers_as_empty() {
        let dir = TestDir::new();
        let recovery = Wal::recover(dir.wal()).unwrap();
        assert!(recovery.entries.is_empty());
        assert_eq!(recovery.discarded_bytes, 0);
    }

    #[test]
    fn a_complete_record_that_does_not_decode_is_corruption_not_a_torn_write() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(1)).unwrap();

        // A complete 3-byte record in the middle, with a checksum that matches its
        // (undecodable) bytes, followed by a valid record.
        let mut bytes = std::fs::read(dir.wal()).unwrap();
        bytes.extend_from_slice(&record_with_good_checksum(&[1, 2, 3]));
        let mut tail = Vec::new();
        encode_record(&entry(1, 2, "after"), &mut tail).unwrap();
        bytes.extend_from_slice(&tail);
        std::fs::write(dir.wal(), &bytes).unwrap();

        assert!(
            matches!(Wal::recover(dir.wal()), Err(WalError::Codec(_))),
            "silently skipping a corrupt record would lose acknowledged data"
        );
        assert_eq!(
            std::fs::read(dir.wal()).unwrap(),
            bytes,
            "and the file must be left alone"
        );
    }

    #[test]
    fn appending_after_recovery_extends_the_clean_log() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        OpenOptions::new()
            .append(true)
            .open(dir.wal())
            .unwrap()
            .write_all(&[1, 2, 3])
            .unwrap();
        drop(wal);

        Wal::recover(dir.wal()).unwrap();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append(&entry(1, 3, "next")).unwrap();

        let replayed = Wal::replay(dir.wal()).unwrap();
        assert_eq!(replayed.len(), 3);
        assert_eq!(replayed[2].command, b"next".to_vec());
    }

    #[test]
    fn truncation_keeps_only_earlier_entries_and_counts_its_sync() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(5)).unwrap();
        wal.truncate_from(3).unwrap();

        let replayed = Wal::replay(dir.wal()).unwrap();
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[1].index, 2);
        assert_eq!(
            wal.sync_count(),
            2,
            "one for the batch, one for the rewritten file"
        );
    }

    // ---- compaction ---------------------------------------------------------

    #[test]
    fn compaction_drops_the_prefix_and_keeps_the_rest_in_order() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(10)).unwrap();
        wal.compact_through(6).unwrap();

        let replayed = Wal::replay(dir.wal()).unwrap();
        assert_eq!(
            replayed.iter().map(|e| e.index).collect::<Vec<_>>(),
            vec![7, 8, 9, 10]
        );
        assert_eq!(replayed[0].command, b"cmd-7".to_vec());
    }

    #[test]
    fn compacting_everything_leaves_an_empty_file_that_can_be_appended_to() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(4)).unwrap();
        wal.compact_through(4).unwrap();
        assert!(Wal::replay(dir.wal()).unwrap().is_empty());

        wal.append(&entry(2, 5, "after")).unwrap();
        let replayed = Wal::replay(dir.wal()).unwrap();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].index, 5);
    }

    #[test]
    fn compaction_survives_a_reopen_and_costs_one_sync() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(5)).unwrap();
        let before = wal.sync_count();
        wal.compact_through(3).unwrap();
        assert_eq!(wal.sync_count(), before + 1);
        drop(wal);

        let recovery = Wal::recover(dir.wal()).unwrap();
        assert_eq!(
            recovery.entries.iter().map(|e| e.index).collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert_eq!(recovery.discarded_bytes, 0);
    }

    #[test]
    fn compacting_twice_or_less_than_before_changes_nothing_more() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(6)).unwrap();
        wal.compact_through(4).unwrap();
        wal.compact_through(4).unwrap();
        wal.compact_through(2).unwrap();
        assert_eq!(Wal::replay(dir.wal()).unwrap().len(), 2);
    }

    #[test]
    fn truncation_still_works_on_a_compacted_log() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(8)).unwrap();
        wal.compact_through(3).unwrap();
        wal.truncate_from(6).unwrap();
        let replayed = Wal::replay(dir.wal()).unwrap();
        assert_eq!(
            replayed.iter().map(|e| e.index).collect::<Vec<_>>(),
            vec![4, 5]
        );
    }

    #[test]
    fn no_temp_file_is_left_behind_by_compaction() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(3)).unwrap();
        wal.compact_through(2).unwrap();
        assert!(!dir.wal().with_extension("wal.tmp").exists());
    }

    // ---- format and checksums ----------------------------------------------

    #[test]
    fn a_new_file_starts_with_the_header_and_every_record_carries_a_checksum() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        assert_eq!(
            std::fs::metadata(dir.wal()).unwrap().len(),
            0,
            "opening writes nothing; the header goes out with the first batch"
        );
        wal.append_batch(&entries(3)).unwrap();

        let bytes = std::fs::read(dir.wal()).unwrap();
        assert_eq!(&bytes[..4], b"QWAL");
        assert_eq!(read_u32(&bytes[4..8]), WAL_FORMAT_VERSION);
        let offsets = record_offsets(&bytes);
        assert_eq!(offsets.len(), 3);
        for offset in offsets {
            let len = read_u32(&bytes[offset..]) as usize;
            assert_eq!(
                read_u32(&bytes[offset + 4..]),
                crc32(&bytes[offset..offset + 4])
            );
            let entry = &bytes[offset + FRAME_LEN..offset + FRAME_LEN + len];
            assert_eq!(read_u32(&bytes[offset + 8..]), crc32(entry));
        }
        assert_eq!(
            Wal::recover(dir.wal()).unwrap().format,
            WalFormat::Checksummed
        );
    }

    #[test]
    fn a_flipped_bit_in_a_middle_record_stops_recovery_names_the_place_and_changes_nothing() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(3)).unwrap();
        let mut bytes = std::fs::read(dir.wal()).unwrap();
        let second = record_offsets(&bytes)[1];
        let last = bytes.len() - 1;
        bytes[second + FRAME_LEN] ^= 0x10; // inside the second record's entry
        std::fs::write(dir.wal(), &bytes).unwrap();
        assert_ne!(second, last);

        let error = Wal::recover(dir.wal()).unwrap_err();
        assert!(
            matches!(
                error,
                WalError::Checksum {
                    offset,
                    after_index: Some(1)
                } if offset == second as u64
            ),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains(&format!("byte {second}")), "{message}");
        assert!(message.contains("index 1"), "{message}");
        assert_eq!(std::fs::read(dir.wal()).unwrap(), bytes, "file untouched");
        assert!(Wal::replay(dir.wal()).is_err());
    }

    #[test]
    fn damage_to_the_last_complete_record_is_corruption_not_a_torn_write() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        let mut bytes = std::fs::read(dir.wal()).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        std::fs::write(dir.wal(), &bytes).unwrap();

        // The record is whole, so it was written in full and may have been
        // acknowledged: dropping it could lose a committed entry.
        assert!(matches!(
            Wal::recover(dir.wal()),
            Err(WalError::Checksum {
                after_index: Some(1),
                ..
            })
        ));
        assert_eq!(std::fs::read(dir.wal()).unwrap(), bytes);
    }

    #[test]
    fn a_damaged_length_is_caught_whether_it_points_inside_the_file_or_past_its_end() {
        for (name, damage) in [("shorter", 0x01u8), ("past the end", 0x80)] {
            let dir = TestDir::new();
            let mut wal = Wal::open(dir.wal()).unwrap();
            wal.append_batch(&entries(3)).unwrap();
            let mut bytes = std::fs::read(dir.wal()).unwrap();
            let second = record_offsets(&bytes)[1];
            bytes[second] ^= damage;
            if damage == 0x80 {
                assert!(
                    second + FRAME_LEN + read_u32(&bytes[second..]) as usize > bytes.len(),
                    "the damaged length must point past the end of the file"
                );
            }
            std::fs::write(dir.wal(), &bytes).unwrap();

            // Read as a torn write, this would cut off records 2 and 3, which were
            // written in full and may have been acknowledged.
            assert!(
                matches!(
                    Wal::recover(dir.wal()),
                    Err(WalError::Checksum {
                        after_index: Some(1),
                        ..
                    })
                ),
                "{name}"
            );
            assert_eq!(std::fs::read(dir.wal()).unwrap(), bytes, "{name}");
        }
    }

    #[test]
    fn a_whole_frame_whose_entry_was_cut_short_is_a_torn_write() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        let good_len = std::fs::metadata(dir.wal()).unwrap().len();
        let mut last = Vec::new();
        encode_record(&entry(1, 3, "a longer command"), &mut last).unwrap();
        OpenOptions::new()
            .append(true)
            .open(dir.wal())
            .unwrap()
            .write_all(&last[..FRAME_LEN + 5])
            .unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();
        assert_eq!(recovery.entries.len(), 2);
        assert_eq!(recovery.discarded_bytes, (FRAME_LEN + 5) as u64);
        assert_eq!(std::fs::metadata(dir.wal()).unwrap().len(), good_len);
    }

    #[test]
    fn a_tail_of_zero_bytes_is_a_torn_write_and_is_cut_off() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        let good_len = std::fs::metadata(dir.wal()).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(dir.wal())
            .unwrap()
            .write_all(&[0u8; 64])
            .unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();

        assert_eq!(recovery.entries.len(), 2);
        assert_eq!(recovery.discarded_bytes, 64);
        assert_eq!(std::fs::metadata(dir.wal()).unwrap().len(), good_len);
    }

    #[test]
    fn a_last_write_whose_end_never_reached_the_disk_is_a_torn_write() {
        // The file grew by a whole batch, but only its first sector was written; the
        // sectors after it read back as zeros. The record crossing the boundary fails its
        // checksum, and so may the frame of the one after it.
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append(&entry(1, 1, "acknowledged")).unwrap();
        let good_len = std::fs::metadata(dir.wal()).unwrap().len();
        let batch: Vec<LogEntry> = (2..=40)
            .map(|i| entry(1, i, "x".repeat(50).as_str()))
            .collect();
        wal.append_batch(&batch).unwrap();
        let mut bytes = std::fs::read(dir.wal()).unwrap();
        assert!(bytes.len() > 3 * SECTOR);
        for byte in &mut bytes[SECTOR..] {
            *byte = 0;
        }
        std::fs::write(dir.wal(), &bytes).unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();
        // Everything wholly inside the first sector survives; nothing past it does.
        let kept = recovery.entries.len() as u64;
        assert!(kept >= 1, "the acknowledged entry is kept");
        assert!(std::fs::metadata(dir.wal()).unwrap().len() <= SECTOR as u64);
        assert!(std::fs::metadata(dir.wal()).unwrap().len() >= good_len);
        assert_eq!(Wal::replay(dir.wal()).unwrap().len() as u64, kept);
    }

    #[test]
    fn damage_followed_by_written_data_is_corruption_even_if_zeros_come_later() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(3)).unwrap();
        let mut bytes = std::fs::read(dir.wal()).unwrap();
        let second = record_offsets(&bytes)[1];
        bytes[second + FRAME_LEN] ^= 0x10;
        // Zeros after the damage, but not reaching back to a sector boundary in front
        // of written data: the damaged record and the one after it were written.
        bytes.extend_from_slice(&[0u8; 100]);
        std::fs::write(dir.wal(), &bytes).unwrap();
        assert!(bytes.len() < SECTOR);

        assert!(matches!(
            Wal::recover(dir.wal()),
            Err(WalError::Checksum { .. })
        ));
    }

    #[test]
    fn zero_bytes_followed_by_data_are_corruption() {
        let dir = TestDir::new();
        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append_batch(&entries(2)).unwrap();
        let mut bytes = std::fs::read(dir.wal()).unwrap();
        let mut tail = vec![0u8; 16];
        encode_record(&entry(1, 3, "after"), &mut tail).unwrap();
        bytes.extend_from_slice(&tail);
        std::fs::write(dir.wal(), &bytes).unwrap();

        assert!(matches!(
            Wal::recover(dir.wal()),
            Err(WalError::Checksum { .. })
        ));
    }

    #[test]
    fn a_first_write_cut_off_inside_the_header_recovers_as_an_empty_log() {
        let dir = TestDir::new();
        std::fs::write(dir.wal(), b"QWA").unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();
        assert!(recovery.entries.is_empty());
        assert_eq!(recovery.discarded_bytes, 3);
        assert_eq!(std::fs::metadata(dir.wal()).unwrap().len(), 0);

        let mut wal = Wal::open(dir.wal()).unwrap();
        wal.append(&entry(1, 1, "first")).unwrap();
        assert_eq!(Wal::replay(dir.wal()).unwrap().len(), 1);
    }

    #[test]
    fn a_format_from_a_newer_build_is_refused_and_left_alone() {
        let dir = TestDir::new();
        let mut bytes = b"QWAL".to_vec();
        bytes.extend_from_slice(&3u32.to_le_bytes());
        std::fs::write(dir.wal(), &bytes).unwrap();

        let error = Wal::recover(dir.wal()).unwrap_err();
        assert!(
            matches!(error, WalError::UnsupportedVersion(3)),
            "{error:?}"
        );
        assert!(error.to_string().contains("version 3"));
        assert!(matches!(
            Wal::open(dir.wal()),
            Err(WalError::UnsupportedVersion(3))
        ));
        assert_eq!(std::fs::read(dir.wal()).unwrap(), bytes);
    }

    // ---- the version-1 format ----------------------------------------------

    #[test]
    fn a_legacy_file_is_read_then_rewritten_with_checksums_when_opened() {
        let dir = TestDir::new();
        std::fs::write(dir.wal(), legacy_file(&entries(4))).unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();
        assert_eq!(recovery.format, WalFormat::Legacy);
        assert_eq!(recovery.entries, entries(4));
        assert_eq!(recovery.discarded_bytes, 0);

        let mut wal = Wal::open(dir.wal()).unwrap();
        assert_eq!(wal.sync_count(), 0, "the upgrade is not an append");
        let bytes = std::fs::read(dir.wal()).unwrap();
        assert_eq!(&bytes[..4], b"QWAL");
        assert_eq!(Wal::replay(dir.wal()).unwrap(), entries(4));

        wal.append(&entry(1, 5, "cmd-5")).unwrap();
        assert_eq!(Wal::replay(dir.wal()).unwrap(), entries(5));
        let recovery = Wal::recover(dir.wal()).unwrap();
        assert_eq!(recovery.format, WalFormat::Checksummed);
        assert!(!dir.wal().with_extension("wal.tmp").exists());
    }

    #[test]
    fn a_legacy_file_with_a_torn_tail_still_recovers() {
        let dir = TestDir::new();
        let mut bytes = legacy_file(&entries(2));
        bytes.extend_from_slice(&[40, 0, 0, 0, 1, 2, 3]);
        std::fs::write(dir.wal(), &bytes).unwrap();

        let recovery = Wal::recover(dir.wal()).unwrap();
        assert_eq!(recovery.entries, entries(2));
        assert_eq!(recovery.discarded_bytes, 7);
        Wal::open(dir.wal()).unwrap();
        assert_eq!(Wal::replay(dir.wal()).unwrap(), entries(2));
    }

    #[test]
    fn compacting_a_legacy_file_writes_the_current_format() {
        let dir = TestDir::new();
        std::fs::write(dir.wal(), legacy_file(&entries(6))).unwrap();
        // Rewrite without going through open's upgrade: the rewrite must not copy the
        // old layout.
        let mut wal = Wal {
            file: open_for_append(&dir.wal()).unwrap(),
            path: dir.wal(),
            sync_count: 0,
            needs_header: false,
            generation: 0,
        };
        wal.compact_through(2).unwrap();
        wal.append(&entry(1, 7, "cmd-7")).unwrap();

        let bytes = std::fs::read(dir.wal()).unwrap();
        assert_eq!(&bytes[..4], b"QWAL");
        assert_eq!(
            Wal::replay(dir.wal())
                .unwrap()
                .iter()
                .map(|e| e.index)
                .collect::<Vec<_>>(),
            vec![3, 4, 5, 6, 7]
        );
    }
}
