//! Snapshot files read and written a piece at a time, so that sending, receiving or loading a
//! snapshot never holds its bytes in memory: only the state it decodes into.
//!
//! - [`SnapshotFile`]: the leader's snapshot, checked once and then read a chunk at a time for
//!   every follower being sent it.
//! - [`PartialSnapshot`]: a snapshot being received, stored as it arrives. Named after the
//!   snapshot it belongs to, so a node that restarts part way through finds what it has.
//! - [`decode_snapshot_file`]: checks a snapshot file all the way through, then decodes it.

use crate::checksum::Crc32;
use crate::disk::{DiskOptions, Import};
use crate::kv_store::KvStore;
use crate::listing::Stored;
use crate::snapshot::{
    decode_payload, parse_header, read_state, read_value, DecodedState, PreparedSnapshot,
    SnapshotError, SnapshotMetadata, HEADER_LEN, SYNC_EVERY,
};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const READ_BUFFER: usize = 1 << 20;

/// Checks a snapshot file from its header to its last byte without holding it: the magic
/// number, the version, that the payload is exactly as long as the header says, and its
/// checksum. Returns the format version and the payload's length.
fn verify(file: &mut File) -> Result<(u32, u64), SnapshotError> {
    file.seek(SeekFrom::Start(0))?;
    let mut header = [0u8; HEADER_LEN];
    let mut got = 0;
    while got < HEADER_LEN {
        match file.read(&mut header[got..])? {
            0 => return Err(SnapshotError::BadMagic),
            n => got += n,
        }
    }
    let header = parse_header(&header)?;
    let found = file.metadata()?.len() - HEADER_LEN as u64;
    if found != header.payload_len {
        return Err(SnapshotError::Truncated {
            expected: header.payload_len,
            found,
        });
    }
    let mut crc = Crc32::new();
    let mut buffer = vec![0u8; READ_BUFFER];
    let mut left = header.payload_len;
    while left > 0 {
        let want = buffer.len().min(left as usize);
        let n = file.read(&mut buffer[..want])?;
        if n == 0 {
            return Err(SnapshotError::Truncated {
                expected: header.payload_len,
                found: header.payload_len - left,
            });
        }
        crc.update(&buffer[..n]);
        left -= n as u64;
    }
    if crc.finish() != header.payload_crc {
        return Err(SnapshotError::ChecksumMismatch);
    }
    Ok((header.version, header.payload_len))
}

/// The payload of a file that [`verify`] has passed, read through a buffer.
fn payload_reader(file: &mut File, payload_len: u64) -> std::io::Result<impl Read + '_> {
    file.seek(SeekFrom::Start(HEADER_LEN as u64))?;
    Ok(BufReader::with_capacity(READ_BUFFER, file).take(payload_len))
}

/// Decodes the snapshot file at `path`, refusing anything damaged, truncated or of an
/// unsupported version. The file is checked all the way through before decoding begins, so
/// the decoder only ever sees bytes the checksum vouches for.
pub fn decode_snapshot_file(path: &Path) -> Result<(SnapshotMetadata, KvStore), SnapshotError> {
    let mut file = File::open(path)?;
    let (version, payload_len) = verify(&mut file)?;
    let decoded = decode_payload(
        version,
        payload_reader(&mut file, payload_len)?,
        payload_len,
    );
    decoded
}

/// Checks the snapshot file at `path` and hands over its keys one by one.
pub(crate) fn read_snapshot_file(
    path: &Path,
    put: impl FnMut(String, Stored) -> Result<(), SnapshotError>,
) -> Result<DecodedState, SnapshotError> {
    let mut file = File::open(path)?;
    let (version, payload_len) = verify(&mut file)?;
    let reader = payload_reader(&mut file, payload_len)?;
    read_state(version, reader, payload_len, put)
}

/// Fills a new data file in `dir` from the snapshot file at `path`, without ever holding more than
/// a small part of it. The data file is deleted with the store, unless that is told to
/// [keep it](KvStore::keep_file).
pub fn import_snapshot_file(
    path: &Path,
    dir: &Path,
    options: DiskOptions,
) -> Result<(SnapshotMetadata, KvStore), SnapshotError> {
    let mut import = Import::new(dir, options)?;
    let state = read_snapshot_file(path, |key, stored| Ok(import.put(key, stored)?))?;
    let metadata = state.metadata;
    let store = import.finish(Some(metadata.clone()), state.sessions, state.clock_ms)?;
    Ok((metadata, store))
}

/// Copies the snapshot file at `from` for the snapshot file `path`, with other metadata: of the
/// state, not a byte is changed, nor its format. `from` must have been checked.
pub(crate) fn copy_with_metadata(
    from: &Path,
    path: &Path,
    metadata: &SnapshotMetadata,
) -> Result<PreparedSnapshot, SnapshotError> {
    let mut file = File::open(from)?;
    let (version, payload_len) = verify(&mut file)?;
    let mut reader = payload_reader(&mut file, payload_len)?;
    let _: SnapshotMetadata = read_value(&mut reader, payload_len)?;
    PreparedSnapshot::write_payload(path, version, |mut out| {
        bincode::serialize_into(&mut out, metadata)?;
        std::io::copy(&mut reader, &mut out)?;
        Ok(())
    })
}

/// A checked snapshot file, open for reading a chunk at a time. Holding it open keeps its
/// contents readable even after a newer snapshot has been renamed over the same path, so a
/// transfer in progress sends one snapshot from start to end.
#[derive(Debug)]
pub struct SnapshotFile {
    file: Arc<File>,
    len: u64,
    /// Deletes a file that was made only to be sent.
    temporary: Option<PreparedSnapshot>,
}

impl Drop for SnapshotFile {
    /// Deleting a file of many gigabytes takes a while, and this can happen in the event loop.
    fn drop(&mut self) {
        if let Some(temporary) = self.temporary.take() {
            let file = self.file.clone();
            std::thread::spawn(move || {
                drop(temporary);
                drop(file);
            });
        }
    }
}

impl SnapshotFile {
    /// Opens the snapshot file at `path` after checking it all the way through (a snapshot
    /// damaged on this disk is not sent on), and reads what it covers.
    pub fn open_checked(path: &Path) -> Result<(SnapshotMetadata, Self), SnapshotError> {
        let mut file = File::open(path)?;
        let (_, payload_len) = verify(&mut file)?;
        // Every version starts the payload with the metadata.
        let metadata = read_value(payload_reader(&mut file, payload_len)?, payload_len)?;
        let len = HEADER_LEN as u64 + payload_len;
        let file = Self {
            file: Arc::new(file),
            len,
            temporary: None,
        };
        Ok((metadata, file))
    }

    /// Opens a file this node has just written, to be sent and deleted after that. Not read
    /// through first, as it can be very large: whoever receives it checks it.
    pub fn temporary(
        prepared: PreparedSnapshot,
    ) -> Result<(SnapshotMetadata, Self), SnapshotError> {
        let mut file = File::open(prepared.path())?;
        let len = file.metadata()?.len();
        let payload_len = len.saturating_sub(HEADER_LEN as u64);
        let metadata = read_value(payload_reader(&mut file, payload_len)?, payload_len)?;
        let file = Self {
            file: Arc::new(file),
            len,
            temporary: Some(prepared),
        };
        Ok((metadata, file))
    }
}

impl raft_core::SnapshotSource for SnapshotFile {
    fn total_len(&self) -> u64 {
        self.len
    }

    /// Reading past the end fails: the file is exactly the snapshot, as checked on opening.
    fn read_at(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
        let mut buffer = vec![0u8; len];
        read_exact_at(&self.file, &mut buffer, offset)?;
        Ok(buffer)
    }
}

#[cfg(unix)]
fn read_exact_at(file: &File, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buffer, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buffer: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    while !buffer.is_empty() {
        match std::os::windows::fs::FileExt::seek_read(file, buffer, offset)? {
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            n => {
                buffer = &mut buffer[n..];
                offset += n as u64;
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn write_all_at(file: &File, data: &[u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, data, offset)
}

#[cfg(windows)]
fn write_all_at(file: &File, mut data: &[u8], mut offset: u64) -> std::io::Result<()> {
    while !data.is_empty() {
        match std::os::windows::fs::FileExt::seek_write(file, data, offset)? {
            0 => return Err(std::io::ErrorKind::WriteZero.into()),
            n => {
                data = &data[n..];
                offset += n as u64;
            }
        }
    }
    Ok(())
}

const PART_PREFIX: &str = "snapshot.";
const PART_EXTENSION: &str = ".part";

/// A snapshot being received from the leader, stored in a file as it arrives.
///
/// The file is named after the snapshot (its index, term and size), and is opened rather than
/// created afresh, so a node that restarts part way through carries on from what it has. That
/// is only ever a shortcut: the whole snapshot is checked against its checksum before it is
/// used, so bytes that did not reach the disk before a crash, or that belong to another copy
/// of the same snapshot, cost a new transfer and nothing else.
#[derive(Debug)]
pub struct PartialSnapshot {
    path: PathBuf,
    file: File,
    len: u64,
    unsynced: u64,
}

impl PartialSnapshot {
    /// Opens the partial file for this snapshot in `dir`, keeping what it holds, and deletes
    /// any partial file of another snapshot: only one transfer is received at a time.
    pub fn open(dir: &Path, index: u64, term: u64, total_len: u64) -> std::io::Result<Self> {
        let name = format!("{PART_PREFIX}{index}-{term}-{total_len}{PART_EXTENSION}");
        remove_partials(dir, |other| other != name);
        let path = dir.join(&name);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        let mut len = file.metadata()?.len();
        if len > total_len {
            file.set_len(0)?;
            len = 0;
        }
        Ok(Self {
            path,
            file,
            len,
            unsynced: 0,
        })
    }

    /// How many bytes of the snapshot are stored.
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether what is stored agrees with `data`, the snapshot's first bytes from the leader,
    /// as far as both go. The first bytes are the header, which holds the payload's length and
    /// checksum, so a match all but proves the stored part comes from the same file.
    pub fn starts_with(&self, data: &[u8]) -> std::io::Result<bool> {
        let n = data.len().min(self.len as usize);
        let mut stored = vec![0u8; n];
        read_exact_at(&self.file, &mut stored, 0)?;
        Ok(stored == data[..n])
    }

    /// Whether a transfer that starts again with `first` (the chunk at offset 0) may carry on
    /// from what is stored: `first` must reach past the header (or at least as far as what is
    /// stored), and agree with it. An empty chunk proves nothing.
    pub fn continues_with(&self, first: &[u8]) -> std::io::Result<bool> {
        let needed = (HEADER_LEN as u64).min(self.len) as usize;
        Ok(!first.is_empty() && first.len() >= needed && self.starts_with(first)?)
    }

    /// Stores the next chunk, which must start where what is stored ends.
    pub fn append(&mut self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        if offset != self.len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("a chunk at {offset}, but {} bytes are stored", self.len),
            ));
        }
        write_all_at(&self.file, data, offset)?;
        self.len += data.len() as u64;
        self.unsynced += data.len() as u64;
        Ok(())
    }

    /// Every few megabytes, a handle to put what was written on the disk with, away from the
    /// caller: left to itself the system collects hundreds of megabytes and writes them out in
    /// one go, and the log, which must reach the same disk before a write is acknowledged,
    /// would wait behind all of it.
    pub fn sync_due(&mut self) -> Option<std::io::Result<File>> {
        if self.unsynced < SYNC_EVERY as u64 {
            return None;
        }
        self.unsynced = 0;
        Some(self.file.try_clone())
    }

    /// Forgets what is stored: the transfer starts over.
    pub fn restart(&mut self) -> std::io::Result<()> {
        self.file.set_len(0)?;
        self.len = 0;
        self.unsynced = 0;
        Ok(())
    }

    /// The whole snapshot is here: puts it on the disk and hands it over, to be checked and
    /// adopted (or deleted, if it is dropped instead).
    pub fn complete(self) -> Result<PreparedSnapshot, SnapshotError> {
        self.file.sync_all()?;
        drop(self.file);
        Ok(PreparedSnapshot::from_complete_file(self.path))
    }
}

/// Deletes the partial files in `dir` whose names `remove` picks.
fn remove_partials(dir: &Path, remove: impl Fn(&str) -> bool) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(PART_PREFIX) && name.ends_with(PART_EXTENSION) && remove(&name) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Deletes the partial files of snapshots that reach no further than `index`: what they
/// would bring is already here.
pub fn remove_partials_through(dir: &Path, index: u64) {
    remove_partials(dir, |name| {
        name[PART_PREFIX.len()..]
            .split('-')
            .next()
            .and_then(|i| i.parse::<u64>().ok())
            .is_none_or(|i| i <= index)
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv_store::Command;
    use crate::snapshot::{encode_snapshot, save_snapshot, SNAPSHOT_FILE};
    use raft_core::{Membership, SnapshotSource};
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
            let dir = std::env::temp_dir().join(format!("quorum-snapfile-{nanos}-{n}"));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn snapshot(&self) -> PathBuf {
            self.0.join(SNAPSHOT_FILE)
        }
        fn names(&self) -> Vec<String> {
            let mut names: Vec<String> = std::fs::read_dir(&self.0)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn metadata(index: u64) -> SnapshotMetadata {
        SnapshotMetadata {
            last_included_index: index,
            last_included_term: 3,
            membership: Membership::of_ids([1, 2, 3]),
        }
    }

    fn state(keys: usize) -> KvStore {
        let mut store = KvStore::new();
        for i in 0..keys {
            store.apply(&Command::Put {
                key: format!("key{i}"),
                value: vec![(i % 251) as u8; 100],
            });
        }
        store
    }

    #[test]
    fn a_file_decodes_to_what_the_bytes_decode_to() {
        let dir = TestDir::new();
        save_snapshot(dir.snapshot(), metadata(40), &state(500)).unwrap();
        let (meta, store) = decode_snapshot_file(&dir.snapshot()).unwrap();
        assert_eq!(meta, metadata(40));
        assert_eq!(store.get("key7"), state(500).get("key7"));
        assert_eq!(store.len(), 500);
    }

    #[test]
    fn a_damaged_or_short_file_is_refused_before_it_is_decoded() {
        let dir = TestDir::new();
        save_snapshot(dir.snapshot(), metadata(40), &state(50)).unwrap();
        let good = std::fs::read(dir.snapshot()).unwrap();

        let mut flipped = good.clone();
        let last = flipped.len() - 1;
        flipped[last] ^= 1;
        std::fs::write(dir.snapshot(), &flipped).unwrap();
        assert!(matches!(
            decode_snapshot_file(&dir.snapshot()),
            Err(SnapshotError::ChecksumMismatch)
        ));
        assert!(matches!(
            SnapshotFile::open_checked(&dir.snapshot()),
            Err(SnapshotError::ChecksumMismatch)
        ));

        std::fs::write(dir.snapshot(), &good[..good.len() - 10]).unwrap();
        assert!(matches!(
            decode_snapshot_file(&dir.snapshot()),
            Err(SnapshotError::Truncated { .. })
        ));
        let mut longer = good.clone();
        longer.extend_from_slice(b"trailing");
        std::fs::write(dir.snapshot(), &longer).unwrap();
        assert!(matches!(
            decode_snapshot_file(&dir.snapshot()),
            Err(SnapshotError::Truncated { .. })
        ));
        std::fs::write(dir.snapshot(), &good[..10]).unwrap();
        assert!(matches!(
            decode_snapshot_file(&dir.snapshot()),
            Err(SnapshotError::BadMagic)
        ));
    }

    #[test]
    fn chunks_read_from_the_file_are_the_file() {
        let dir = TestDir::new();
        save_snapshot(dir.snapshot(), metadata(40), &state(300)).unwrap();
        let bytes = std::fs::read(dir.snapshot()).unwrap();
        let (meta, file) = SnapshotFile::open_checked(&dir.snapshot()).unwrap();
        assert_eq!(meta, metadata(40));
        assert_eq!(file.total_len(), bytes.len() as u64);
        assert_eq!(file.read_at(0, 100).unwrap(), bytes[..100]);
        let end = bytes.len() - 7;
        assert_eq!(file.read_at(end as u64, 7).unwrap(), bytes[end..]);
        assert!(file.read_at(end as u64, 8).is_err(), "past the end");
    }

    #[test]
    fn an_open_snapshot_keeps_its_contents_when_a_newer_one_replaces_it() {
        let dir = TestDir::new();
        save_snapshot(dir.snapshot(), metadata(40), &state(300)).unwrap();
        let before = std::fs::read(dir.snapshot()).unwrap();
        let (_, file) = SnapshotFile::open_checked(&dir.snapshot()).unwrap();
        save_snapshot(dir.snapshot(), metadata(90), &state(10)).unwrap();
        assert_ne!(std::fs::read(dir.snapshot()).unwrap(), before);
        assert_eq!(
            file.read_at(0, before.len()).unwrap(),
            before,
            "the transfer goes on sending the snapshot it began"
        );
    }

    #[test]
    fn a_snapshot_received_in_chunks_is_checked_and_adopted() {
        let dir = TestDir::new();
        let bytes = encode_snapshot(&metadata(40), &state(300)).unwrap();
        let total = bytes.len() as u64;
        let mut part = PartialSnapshot::open(&dir.0, 40, 3, total).unwrap();
        for (i, chunk) in bytes.chunks(1000).enumerate() {
            part.append(i as u64 * 1000, chunk).unwrap();
        }
        let prepared = part.complete().unwrap();
        let (meta, store) = decode_snapshot_file(prepared.path()).unwrap();
        assert_eq!((meta, store.len()), (metadata(40), 300));
        prepared.adopt(&dir.snapshot()).unwrap();
        assert_eq!(std::fs::read(dir.snapshot()).unwrap(), bytes);
        assert_eq!(dir.names(), vec![SNAPSHOT_FILE.to_string()]);
    }

    #[test]
    fn a_partial_snapshot_is_found_again_after_a_restart() {
        let dir = TestDir::new();
        let bytes = encode_snapshot(&metadata(40), &state(300)).unwrap();
        let total = bytes.len() as u64;
        let mut part = PartialSnapshot::open(&dir.0, 40, 3, total).unwrap();
        part.append(0, &bytes[..5000]).unwrap();
        drop(part); // the node stops

        let part = PartialSnapshot::open(&dir.0, 40, 3, total).unwrap();
        assert_eq!(part.len(), 5000);
        assert!(part.starts_with(&bytes[..1000]).unwrap());
        assert!(part.starts_with(&bytes).unwrap(), "as far as both go");
        let mut other = bytes.clone();
        other[17] ^= 1; // another copy of the snapshot: a different checksum in the header
        assert!(!part.starts_with(&other[..1000]).unwrap());

        // Whether a transfer starting again may carry on from it.
        assert!(part.continues_with(&bytes[..1000]).unwrap());
        assert!(
            !part.continues_with(&other[..1000]).unwrap(),
            "another copy"
        );
        assert!(
            !part.continues_with(&bytes[..10]).unwrap(),
            "short of the header"
        );
        assert!(!part.continues_with(&[]).unwrap());
    }

    #[test]
    fn a_chunk_out_of_place_is_refused_and_a_restart_empties_the_file() {
        let dir = TestDir::new();
        let mut part = PartialSnapshot::open(&dir.0, 40, 3, 100).unwrap();
        part.append(0, &[1; 30]).unwrap();
        assert!(part.append(60, &[1; 10]).is_err());
        assert_eq!(part.len(), 30);
        part.restart().unwrap();
        assert!(part.is_empty());
        part.append(0, &[2; 10]).unwrap();
        assert!(part.starts_with(&[2; 10]).unwrap());
    }

    #[test]
    fn only_one_snapshot_is_received_at_a_time() {
        let dir = TestDir::new();
        let mut first = PartialSnapshot::open(&dir.0, 40, 3, 100).unwrap();
        first.append(0, &[1; 30]).unwrap();
        drop(first);
        let _second = PartialSnapshot::open(&dir.0, 90, 4, 200).unwrap();
        assert_eq!(dir.names(), vec!["snapshot.90-4-200.part".to_string()]);
        // A file longer than the snapshot it is named after cannot be part of it.
        std::fs::write(dir.0.join("snapshot.90-4-200.part"), [0; 300]).unwrap();
        assert!(PartialSnapshot::open(&dir.0, 90, 4, 200)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn partial_files_a_snapshot_already_covers_are_removed() {
        let dir = TestDir::new();
        drop(PartialSnapshot::open(&dir.0, 40, 3, 100).unwrap());
        std::fs::write(dir.0.join("snapshot.90-4-200.part"), []).unwrap();
        remove_partials_through(&dir.0, 50);
        assert_eq!(dir.names(), vec!["snapshot.90-4-200.part".to_string()]);
        remove_partials_through(&dir.0, 90);
        assert!(dir.names().is_empty());
    }

    #[test]
    fn writing_through_the_partial_file_asks_for_a_sync_every_few_megabytes() {
        let dir = TestDir::new();
        let mut part = PartialSnapshot::open(&dir.0, 40, 3, 64 << 20).unwrap();
        let chunk = vec![0u8; 1 << 20];
        let mut syncs = 0;
        for i in 0..10u64 {
            part.append(i << 20, &chunk).unwrap();
            if let Some(handle) = part.sync_due() {
                handle.unwrap().sync_data().unwrap();
                syncs += 1;
            }
        }
        assert_eq!(syncs, 10 / (SYNC_EVERY >> 20));
    }
}
