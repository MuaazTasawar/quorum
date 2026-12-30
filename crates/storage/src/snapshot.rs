use crate::checksum::{crc32, Crc32};
use crate::cluster_version::CLUSTER_VERSION;
use crate::disk::DiskError;
use crate::kv_store::{ClientSession, FrozenState, KvStore};
use crate::listing::Stored;
use raft_core::Membership;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Name of the snapshot file inside a node's storage directory.
pub const SNAPSHOT_FILE: &str = "snapshot.snap";

/// Identifies a file as a snapshot, so a different file (or one from some older,
/// unframed format) is refused outright instead of being fed to the decoder.
const MAGIC: [u8; 4] = *b"QSNP";

/// The newest snapshot file format this build writes and reads. A file written by a newer
/// version is refused with a clear error instead of being misread: a node that
/// silently misinterprets its own snapshot would corrupt every answer it gives.
///
/// Version 2 added the client sessions to the state. Version 1 files (key-value data only)
/// are still read, as a state with no sessions.
///
/// Version 3 added the state machine's clock and each session's time of last use. Version 2
/// files are read as a state with no clock, whose sessions start counting their idle time at
/// the first sweep.
///
/// Version 4 added each session's refused transactions. Version 3 files are read as sessions
/// without any, which is what they had.
///
/// Version 5 added to each value when it expires. Version 4 files are read as values that do not.
///
/// Version 6 added the cluster version. It is written only once that is 1 or more, so for as long
/// as a member may run a build that reads no more than version 5, that is what it is sent.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 6;

/// The format that a state is written in.
fn format_version(cluster_version: u32) -> u32 {
    match cluster_version {
        0 => 5,
        _ => 6,
    }
}

/// The oldest snapshot format this build still reads.
const OLDEST_READABLE_VERSION: u32 = 1;

/// magic (4) + version (4) + payload length (8) + payload CRC-32 (4).
pub(crate) const HEADER_LEN: usize = 4 + 4 + 8 + 4;

/// Marks the point up to which a snapshot has captured the state machine, and
/// everything else a node needs in order to carry on without the entries it covers.
/// Once a snapshot with `last_included_index = N` exists, every WAL entry with
/// index <= N is redundant (its effect is already folded into the snapshot) and
/// can be discarded: this is Raft's log compaction (§7 in the paper), preventing
/// the WAL from growing forever on a long-running cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMetadata {
    pub last_included_index: u64,
    pub last_included_term: u64,
    /// The cluster's voting members as of `last_included_index`, with addresses.
    /// Membership lives in the log, so discarding the log would discard it too; the
    /// snapshot carries it forward. After a restart this, not the environment, is
    /// the starting point that later configuration entries build on.
    pub membership: Membership,
}

#[derive(Serialize)]
struct SnapshotPayloadRef<'a, S> {
    metadata: &'a SnapshotMetadata,
    state: &'a S,
}

/// A session in a version 2 file: no times.
#[derive(Deserialize)]
struct ClientSessionV2 {
    floor: u64,
    applied: BTreeSet<u64>,
    last_used: u64,
}

/// A session in a version 3 file: no refused transactions.
#[derive(Deserialize)]
struct ClientSessionV3 {
    floor: u64,
    applied: BTreeSet<u64>,
    last_used: u64,
    last_active_ms: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("encode/decode error: {0}")]
    Codec(#[from] encoding::Error),
    #[error("not a snapshot file (bad magic bytes)")]
    BadMagic,
    #[error(
        "snapshot format version {found} is not supported by this build \
         (it reads version {supported}); it was probably written by a newer release"
    )]
    UnsupportedVersion { found: u32, supported: u32 },
    #[error("snapshot file is incomplete: expected {expected} bytes of payload, found {found}")]
    Truncated { expected: u64, found: u64 },
    #[error("snapshot file is corrupt: checksum mismatch")]
    ChecksumMismatch,
    #[error(
        "the snapshot is of a cluster at version {found}, and this build supports versions up to \
         {supported}: use a newer release"
    )]
    NewerCluster { found: u32, supported: u32 },
    #[error("snapshot file is corrupt: it holds more than format version {version} describes")]
    TrailingBytes { version: u32 },
    #[error(transparent)]
    Disk(#[from] DiskError),
}

/// Encodes a snapshot into the bytes of a snapshot file: a magic number, a format
/// version, the payload length and a checksum, then the payload. These are also the
/// bytes sent to a follower that needs the snapshot, so what travels over the wire is
/// checked the same way as what is read back from disk.
pub fn encode_snapshot(
    metadata: &SnapshotMetadata,
    state: &KvStore,
) -> Result<Vec<u8>, SnapshotError> {
    let payload = encoding::to_vec(&SnapshotPayloadRef { metadata, state })?;
    let mut encoded = Vec::with_capacity(HEADER_LEN + payload.len());
    encoded.extend_from_slice(&header(
        format_version(state.cluster_version()),
        payload.len() as u64,
        crc32(&payload),
    ));
    encoded.extend_from_slice(&payload);
    Ok(encoded)
}

fn header(version: u32, payload_len: u64, payload_crc: u32) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[..4].copy_from_slice(&MAGIC);
    header[4..8].copy_from_slice(&version.to_le_bytes());
    header[8..16].copy_from_slice(&payload_len.to_le_bytes());
    header[16..].copy_from_slice(&payload_crc.to_le_bytes());
    header
}

/// A complete, durable snapshot file that is not the node's snapshot yet: it sits next to the
/// real one under a temporary name until [`adopt`](Self::adopt) renames it into place.
///
/// Writing (slow, proportional to the state) and adopting (a rename) are separate so that the
/// first can be done by another thread, while the thread that owns the node's storage keeps the
/// decision: by the time the file is ready a newer snapshot may have arrived from the leader.
/// Dropped without being adopted, the file is deleted.
#[derive(Debug)]
pub struct PreparedSnapshot {
    tmp_path: PathBuf,
    adopted: bool,
}

impl PreparedSnapshot {
    /// A complete snapshot file already on the disk (synced), at `path`.
    pub(crate) fn from_complete_file(path: PathBuf) -> Self {
        Self {
            tmp_path: path,
            adopted: false,
        }
    }

    /// Where the file is until it is adopted.
    pub fn path(&self) -> &Path {
        &self.tmp_path
    }

    /// Writes a snapshot of `state` for the snapshot file `path`. The state is encoded straight
    /// into the file, so nothing but a write buffer is held in memory for it. The file is the
    /// same, byte for byte, as [`encode_snapshot`] would give.
    pub fn write(
        path: &Path,
        metadata: &SnapshotMetadata,
        state: &FrozenState,
    ) -> Result<Self, SnapshotError> {
        Self::write_state(path, metadata, state, state.cluster_version())
    }

    pub(crate) fn write_state(
        path: &Path,
        metadata: &SnapshotMetadata,
        state: &impl Serialize,
        cluster_version: u32,
    ) -> Result<Self, SnapshotError> {
        Self::write_payload(path, format_version(cluster_version), |out| {
            Ok(encoding::to_writer(
                out,
                &SnapshotPayloadRef { metadata, state },
            )?)
        })
    }

    /// Writes a snapshot file of the given format version whose payload is what `fill` writes.
    pub(crate) fn write_payload(
        path: &Path,
        version: u32,
        fill: impl FnOnce(&mut dyn Write) -> Result<(), SnapshotError>,
    ) -> Result<Self, SnapshotError> {
        Self::create(path, |file| {
            // The length and checksum are known only at the end: leave room, then come back.
            file.write_all(&[0; HEADER_LEN])?;
            let mut out = BufWriter::with_capacity(
                WRITE_BUFFER,
                Checksummed {
                    inner: SteadyWriter::new(&mut *file),
                    crc: Crc32::new(),
                    len: 0,
                },
            );
            fill(&mut out)?;
            let payload = out.into_inner().map_err(|e| e.into_error())?;
            let header = header(version, payload.len, payload.crc.finish());
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&header)?;
            Ok(())
        })
    }

    /// Writes snapshot file bytes received from another node for the snapshot file `path`.
    pub fn write_bytes(path: &Path, bytes: &[u8]) -> Result<Self, SnapshotError> {
        Self::create(path, |file| Ok(SteadyWriter::new(file).write_all(bytes)?))
    }

    fn create(
        path: &Path,
        fill: impl FnOnce(&mut File) -> Result<(), SnapshotError>,
    ) -> Result<Self, SnapshotError> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let tmp_path = path.with_extension(format!("{}-{n}.{TMP_EXTENSION}", std::process::id()));
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        // From here on a failure deletes the half-written file.
        let prepared = Self {
            tmp_path,
            adopted: false,
        };
        let written = fill(&mut file).and_then(|()| Ok(file.sync_all()?));
        drop(file); // before the file is renamed or, on failure, deleted
        written.map(|()| prepared)
    }

    /// Makes this the snapshot file `path`, atomically replacing the one before it: a reader
    /// sees the old file or the new one, never a mixture.
    pub fn adopt(mut self, path: &Path) -> Result<(), SnapshotError> {
        std::fs::rename(&self.tmp_path, path)?;
        self.adopted = true;
        Ok(())
    }
}

impl Drop for PreparedSnapshot {
    fn drop(&mut self) {
        if !self.adopted {
            let _ = std::fs::remove_file(&self.tmp_path);
        }
    }
}

const TMP_EXTENSION: &str = "snap.tmp";
const WRITE_BUFFER: usize = 1 << 20;

/// Deletes the temporary snapshot and backup files a process left in `dir` when it died before
/// it was done with them.
pub(crate) fn remove_leftovers(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let ours = name.starts_with("snapshot.") || name.starts_with("backup.");
        if ours && name.ends_with(TMP_EXTENSION) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Writes a large file a piece at a time, each on the disk before the next is begun.
///
/// Left to itself the system collects hundreds of megabytes in memory and writes them out in one
/// go, and the node's log, which has to reach the same disk before a write is acknowledged, waits
/// behind all of it. This way it never waits behind more than one piece.
pub(crate) struct SteadyWriter<'a> {
    file: &'a mut File,
    unsynced: usize,
}

pub(crate) const SYNC_EVERY: usize = 4 << 20;

impl<'a> SteadyWriter<'a> {
    pub(crate) fn new(file: &'a mut File) -> Self {
        Self { file, unsynced: 0 }
    }
}

impl Write for SteadyWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let room = SYNC_EVERY - self.unsynced;
        let written = self.file.write(&buf[..buf.len().min(room)])?;
        self.unsynced += written;
        if self.unsynced >= SYNC_EVERY {
            self.file.sync_data()?;
            self.unsynced = 0;
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// Counts and checksums what is written through it.
struct Checksummed<W> {
    inner: W,
    crc: Crc32,
    len: u64,
}

impl<W: Write> Write for Checksummed<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.crc.update(&buf[..written]);
        self.len += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Writes snapshot file bytes atomically: to a temp file, fsync, then rename over the
/// real path. Same crash-safety reasoning as `Wal::truncate_from` - a reader must
/// never observe a half-written snapshot.
pub fn write_snapshot_bytes(path: impl AsRef<Path>, bytes: &[u8]) -> Result<(), SnapshotError> {
    PreparedSnapshot::write_bytes(path.as_ref(), bytes)?.adopt(path.as_ref())
}

/// Writes a snapshot atomically (see `write_snapshot_bytes`). The file carries a magic
/// number, a format version, the payload length and a checksum, so damage is detected
/// on load instead of being decoded as if it were state.
pub fn save_snapshot(
    path: impl AsRef<Path>,
    metadata: SnapshotMetadata,
    state: &KvStore,
) -> Result<(), SnapshotError> {
    write_snapshot_bytes(path, &encode_snapshot(&metadata, state)?)
}

/// What a snapshot file's header says: its format version, and the length and checksum of
/// the payload after it.
pub(crate) struct Header {
    pub version: u32,
    pub payload_len: u64,
    pub payload_crc: u32,
}

/// Reads a snapshot file's header. Anything shorter than a header, or without the magic
/// number, is not a snapshot; a version this build does not read is refused.
pub(crate) fn parse_header(bytes: &[u8]) -> Result<Header, SnapshotError> {
    if bytes.len() < HEADER_LEN || bytes[..4] != MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().expect("4 bytes"));
    if !(OLDEST_READABLE_VERSION..=SNAPSHOT_FORMAT_VERSION).contains(&version) {
        return Err(SnapshotError::UnsupportedVersion {
            found: version,
            supported: SNAPSHOT_FORMAT_VERSION,
        });
    }
    Ok(Header {
        version,
        payload_len: u64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes")),
        payload_crc: u32::from_le_bytes(bytes[16..20].try_into().expect("4 bytes")),
    })
}

/// Checks the header and checksum of snapshot file bytes and returns the format version
/// and the payload.
fn verified_payload(bytes: &[u8]) -> Result<(u32, &[u8]), SnapshotError> {
    let header = parse_header(bytes)?;
    let payload = &bytes[HEADER_LEN..];
    if payload.len() as u64 != header.payload_len {
        return Err(SnapshotError::Truncated {
            expected: header.payload_len,
            found: payload.len() as u64,
        });
    }
    if crc32(payload) != header.payload_crc {
        return Err(SnapshotError::ChecksumMismatch);
    }
    Ok((header.version, payload))
}

/// Decodes snapshot file bytes, refusing anything damaged, truncated or of an
/// unsupported version.
pub fn decode_snapshot(bytes: &[u8]) -> Result<(SnapshotMetadata, KvStore), SnapshotError> {
    let (version, payload) = verified_payload(bytes)?;
    decode_payload(version, payload, payload.len() as u64)
}

/// Reads one value from a payload of `len` bytes. A length inside the payload that goes beyond its end is an error before any memory is reserved
/// for it: the checksum proves that the sender wrote those bytes, not that they make sense.
pub(crate) fn read_value<T: serde::de::DeserializeOwned>(
    reader: impl std::io::Read,
    len: u64,
) -> Result<T, encoding::Error> {
    encoding::from_reader(reader, len)
}

/// The part of a state that is not keys and values.
pub(crate) struct DecodedState {
    pub metadata: SnapshotMetadata,
    pub sessions: BTreeMap<u64, Arc<ClientSession>>,
    pub clock_ms: u64,
    pub cluster_version: u32,
}

/// Refuses the state of a cluster that has moved on to a version this build does not support.
pub(crate) fn supported(cluster_version: u32) -> Result<u32, SnapshotError> {
    if cluster_version > CLUSTER_VERSION {
        return Err(SnapshotError::NewerCluster {
            found: cluster_version,
            supported: CLUSTER_VERSION,
        });
    }
    Ok(cluster_version)
}

/// Decodes a payload of the given format version from `reader` into memory. It must already have
/// been checked against the header's checksum: nothing else stands between damage and the decoder.
pub(crate) fn decode_payload(
    version: u32,
    reader: impl std::io::Read,
    len: u64,
) -> Result<(SnapshotMetadata, KvStore), SnapshotError> {
    let mut data = Vec::new();
    let decoded = read_state(version, reader, len, |key, stored| {
        data.push((key, stored));
        Ok(())
    })?;
    let data = data.into_iter().collect();
    let store = KvStore::from_parts(
        data,
        decoded.sessions,
        decoded.clock_ms,
        decoded.cluster_version,
    );
    Ok((decoded.metadata, store))
}

/// The same, but hands over the keys one by one, in key order, instead of holding them all.
///
/// The payload is read a piece at a time: the metadata, the number of keys, each key with its
/// value, the sessions, the clock, the cluster version. The encoding has nothing between two pieces, so this is the
/// same as reading the whole of it at once.
pub(crate) fn read_state(
    version: u32,
    mut reader: impl std::io::Read,
    len: u64,
    mut put: impl FnMut(String, Stored) -> Result<(), SnapshotError>,
) -> Result<DecodedState, SnapshotError> {
    let reader = &mut reader;
    let metadata = read_value(&mut *reader, len)?;
    let keys: u64 = read_value(&mut *reader, len)?;
    for _ in 0..keys {
        // Values did not expire before version 5.
        let (key, stored) = if version >= 5 {
            read_value(&mut *reader, len)?
        } else {
            let (key, value) = read_value(&mut *reader, len)?;
            let expires_at_ms = 0;
            (
                key,
                Stored {
                    value,
                    expires_at_ms,
                },
            )
        };
        put(key, stored)?;
    }
    let sessions = match version {
        1 => BTreeMap::new(),
        2 => {
            let sessions: BTreeMap<u64, ClientSessionV2> = read_value(&mut *reader, len)?;
            let session = |s: ClientSessionV2| ClientSession {
                floor: s.floor,
                applied: s.applied,
                last_used: s.last_used,
                last_active_ms: None,
                refused: BTreeMap::new(),
            };
            let sessions = sessions.into_iter();
            sessions.map(|(id, s)| (id, Arc::new(session(s)))).collect()
        }
        3 => {
            let sessions: BTreeMap<u64, ClientSessionV3> = read_value(&mut *reader, len)?;
            let session = |s: ClientSessionV3| ClientSession {
                floor: s.floor,
                applied: s.applied,
                last_used: s.last_used,
                last_active_ms: s.last_active_ms,
                refused: BTreeMap::new(),
            };
            let sessions = sessions.into_iter();
            sessions.map(|(id, s)| (id, Arc::new(session(s)))).collect()
        }
        _ => read_value(&mut *reader, len)?,
    };
    let clock_ms = if version >= 3 {
        read_value(&mut *reader, len)?
    } else {
        0
    };
    let cluster_version = if version >= 6 {
        supported(read_value(&mut *reader, len)?)?
    } else {
        0
    };
    // The checksum does not cover the header. A damaged version number that names another
    // readable format shows here: each format has fields that the one before it lacks.
    if reader.read(&mut [0u8; 1])? != 0 {
        return Err(SnapshotError::TrailingBytes { version });
    }
    Ok(DecodedState {
        metadata,
        sessions,
        clock_ms,
        cluster_version,
    })
}

/// The format version of a snapshot file that holds no state but the name of the database file
/// that does (see [`crate::disk`]). Far from the numbers of the real formats, and unknown to
/// builds that cannot read such a database: they refuse to start instead of starting empty.
const DATA_FILE_VERSION: u32 = 1000;

/// A snapshot file that says: the state is in the database file `name`, beside this one.
pub(crate) fn name_data_file(path: &Path, name: &str) -> Result<PreparedSnapshot, SnapshotError> {
    PreparedSnapshot::write_payload(path, DATA_FILE_VERSION, |out| {
        Ok(encoding::to_writer(out, name)?)
    })
}

/// The name of the database file that the snapshot file at `path` points to; `None` if it holds
/// a state itself, or does not exist.
pub(crate) fn data_file_name(path: &Path) -> Result<Option<String>, SnapshotError> {
    let mut head = Vec::new();
    match File::open(path) {
        Ok(file) => file.take(4096).read_to_end(&mut head)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let is_one =
        head.get(..4) == Some(&MAGIC) && head.get(4..8) == Some(&DATA_FILE_VERSION.to_le_bytes());
    if !is_one {
        return Ok(None);
    }
    let (header, payload) = head
        .split_at_checked(HEADER_LEN)
        .ok_or(SnapshotError::BadMagic)?;
    if payload.len() as u64 != u64::from_le_bytes(header[8..16].try_into().expect("8 bytes"))
        || header[16..] != crc32(payload).to_le_bytes()
    {
        return Err(SnapshotError::ChecksumMismatch);
    }
    Ok(Some(encoding::from_slice(payload)?))
}

/// Reads just the position and membership out of snapshot file bytes, after the same
/// integrity checks as `decode_snapshot` but without decoding the state itself. A
/// leader uses this to tell a follower which snapshot is on its way.
pub fn peek_snapshot_metadata(bytes: &[u8]) -> Result<SnapshotMetadata, SnapshotError> {
    // The metadata is the first thing in the payload; the state follows it.
    // Every version starts the payload with the metadata.
    Ok(encoding::from_slice(verified_payload(bytes)?.1)?)
}

/// Loads the most recent snapshot, if one exists. Called at startup, before WAL
/// replay: the node restores the snapshot first, then replays only the WAL
/// entries *after* `last_included_index` on top of it, rather than replaying
/// the entire history from scratch every restart.
///
/// A snapshot that is damaged, from an unsupported version, or not a snapshot at
/// all is an ERROR, never "no snapshot": the log before it may already have been
/// discarded, so quietly starting empty would lose acknowledged data.
pub fn load_snapshot(
    path: impl AsRef<Path>,
) -> Result<Option<(SnapshotMetadata, KvStore)>, SnapshotError> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(None);
    }
    crate::snapshot_file::decode_snapshot_file(path).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv_store::{ApplyOutcome, Command};
    use crate::transaction::{Check, Expected, Transaction, Write};
    use std::collections::HashMap;
    use std::path::PathBuf;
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
            let dir = std::env::temp_dir().join(format!("quorum-snap-{nanos}-{n}"));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn path(&self) -> PathBuf {
            self.0.join(SNAPSHOT_FILE)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn metadata(index: u64, term: u64) -> SnapshotMetadata {
        SnapshotMetadata {
            last_included_index: index,
            last_included_term: term,
            membership: Membership::new([
                (1, "node1:7000".to_string()),
                (2, "node2:7000".to_string()),
                (4, "node4:7000".to_string()),
            ]),
        }
    }

    fn state() -> KvStore {
        let mut store = KvStore::new();
        store.apply(&Command::Put {
            key: "alpha".into(),
            value: b"1".to_vec(),
        });
        // A value that is not valid UTF-8 must survive untouched.
        store.apply(&Command::Put {
            key: "bin".into(),
            value: vec![0, 159, 146, 150, 255],
        });
        store
    }

    fn files_in(dir: &TestDir) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&dir.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_streamed_snapshot_is_the_same_file_as_one_encoded_in_memory() {
        let dir = TestDir::new();
        let mut store = state();
        store.apply_entry(7, &Command::RegisterSession);
        let expected = encode_snapshot(&metadata(42, 3), &store).unwrap();
        let frozen = store.freeze();
        PreparedSnapshot::write(&dir.path(), &metadata(42, 3), &frozen)
            .unwrap()
            .adopt(&dir.path())
            .unwrap();
        assert_eq!(std::fs::read(dir.path()).unwrap(), expected);
        assert_eq!(files_in(&dir), vec![SNAPSHOT_FILE]);
        let (loaded, store) = load_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(loaded, metadata(42, 3));
        assert_eq!(store.get("alpha"), Some(b"1".to_vec()));
        assert!(store.session(7).is_some());
    }

    #[test]
    fn a_snapshot_of_many_pieces_is_written_whole() {
        let dir = TestDir::new();
        let mut store = KvStore::new();
        let value: Vec<u8> = (0..2 * SYNC_EVERY + 12_345)
            .map(|i| (i % 251) as u8)
            .collect();
        store.apply(&Command::Put {
            key: "big".into(),
            value,
        });
        let expected = encode_snapshot(&metadata(1, 1), &store).unwrap();
        PreparedSnapshot::write(&dir.path(), &metadata(1, 1), &store.freeze())
            .unwrap()
            .adopt(&dir.path())
            .unwrap();
        assert!(std::fs::read(dir.path()).unwrap() == expected);
        write_snapshot_bytes(dir.path(), &expected).unwrap();
        assert!(std::fs::read(dir.path()).unwrap() == expected);
    }

    #[test]
    fn a_prepared_snapshot_changes_nothing_until_adopted_and_cleans_up_if_it_never_is() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(1, 1), &state()).unwrap();
        let before = std::fs::read(dir.path()).unwrap();

        let prepared =
            PreparedSnapshot::write(&dir.path(), &metadata(2, 1), &state().freeze()).unwrap();
        assert_eq!(std::fs::read(dir.path()).unwrap(), before);
        assert_eq!(files_in(&dir).len(), 2, "the new one waits next to it");
        drop(prepared);
        assert_eq!(files_in(&dir), vec![SNAPSHOT_FILE]);
        assert_eq!(std::fs::read(dir.path()).unwrap(), before);
    }

    #[test]
    fn files_left_by_a_crash_are_removed_and_nothing_else() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(1, 1), &state()).unwrap();
        for name in ["snapshot.snap.tmp", "snapshot.99-3.snap.tmp", "wal.log"] {
            std::fs::write(dir.0.join(name), b"x").unwrap();
        }
        remove_leftovers(&dir.0);
        assert_eq!(files_in(&dir), vec![SNAPSHOT_FILE, "wal.log"]);
    }

    #[test]
    fn a_snapshot_round_trips_its_position_membership_and_state() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(42, 3), &state()).unwrap();

        let (loaded, store) = load_snapshot(dir.path())
            .unwrap()
            .expect("a snapshot exists");
        assert_eq!(loaded, metadata(42, 3));
        assert_eq!(store.len(), 2);
        assert_eq!(store.get("alpha"), Some(b"1".to_vec()));
        assert_eq!(store.get("bin"), Some(vec![0, 159, 146, 150, 255]));
    }

    #[test]
    fn no_file_means_no_snapshot() {
        let dir = TestDir::new();
        assert!(load_snapshot(dir.path()).unwrap().is_none());
    }

    #[test]
    fn a_later_snapshot_replaces_the_earlier_one_and_leaves_no_temp_file() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(10, 1), &state()).unwrap();
        save_snapshot(dir.path(), metadata(20, 2), &KvStore::new()).unwrap();
        let (loaded, store) = load_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(loaded.last_included_index, 20);
        assert!(store.is_empty());
        assert!(!dir.path().with_extension("snap.tmp").exists());
    }

    #[test]
    fn the_file_starts_with_the_magic_and_the_version() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(1, 1), &state()).unwrap();
        let bytes = std::fs::read(dir.path()).unwrap();
        assert_eq!(&bytes[..4], b"QSNP");
        assert_eq!(
            u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            format_version(0)
        );
    }

    #[test]
    fn a_snapshot_from_a_newer_version_is_refused_with_a_clear_error() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(1, 1), &state()).unwrap();
        let mut bytes = std::fs::read(dir.path()).unwrap();
        bytes[4..8].copy_from_slice(&(SNAPSHOT_FORMAT_VERSION + 1).to_le_bytes());
        std::fs::write(dir.path(), &bytes).unwrap();

        let error = load_snapshot(dir.path()).unwrap_err();
        assert!(
            matches!(error, SnapshotError::UnsupportedVersion { found, .. } if found == SNAPSHOT_FORMAT_VERSION + 1),
            "{error}"
        );
        assert!(error.to_string().contains("newer release"));
    }

    #[test]
    fn sessions_survive_a_snapshot() {
        let mut store = state();
        store.apply_entry(7, &Command::RegisterSession);
        store.apply_entry(
            8,
            &Command::Session {
                client_id: 7,
                seq: 1,
                first_unanswered: 1,
                command: Box::new(Command::Delete {
                    key: "alpha".into(),
                }),
            },
        );
        let (_, loaded) =
            decode_snapshot(&encode_snapshot(&metadata(8, 1), &store).unwrap()).unwrap();
        // A transaction that was refused stays refused.
        let refused = Command::Session {
            client_id: 7,
            seq: 2,
            first_unanswered: 1,
            command: Box::new(Command::Transaction(Transaction {
                checks: vec![Check {
                    key: "alpha".into(),
                    expected: Expected::Present,
                }],
                writes: vec![Write {
                    key: "alpha".into(),
                    value: None,
                }],
            })),
        };
        let conflict = ApplyOutcome::Conflict(0);
        assert_eq!(store.apply_entry(9, &refused), conflict);
        let (_, mut later) =
            decode_snapshot(&encode_snapshot(&metadata(9, 1), &store).unwrap()).unwrap();
        assert_eq!(later.session(7), store.session(7));
        later.apply(&Command::Put {
            key: "alpha".into(),
            value: b"back".to_vec(),
        });
        assert_eq!(later.apply_entry(10, &refused), conflict);
        assert!(loaded.session(7).unwrap().refused.is_empty());
        assert!(loaded.get("alpha").is_none());
    }

    /// A snapshot written before sessions existed: the version 1 layout, built by hand.
    #[test]
    fn a_version_1_snapshot_still_loads_with_no_sessions() {
        #[derive(Serialize)]
        struct V1<'a> {
            metadata: &'a SnapshotMetadata,
            data: HashMap<String, Vec<u8>>,
        }
        let data = HashMap::from([("alpha".to_string(), b"1".to_vec())]);
        let payload = encoding::to_vec(&V1 {
            metadata: &metadata(5, 2),
            data,
        })
        .unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);

        assert_eq!(peek_snapshot_metadata(&bytes).unwrap(), metadata(5, 2));
        let (loaded, store) = decode_snapshot(&bytes).unwrap();
        assert_eq!(loaded, metadata(5, 2));
        assert_eq!(store.get("alpha"), Some(b"1".to_vec()));
        assert_eq!(store.session_count(), 0);
    }

    /// A snapshot written before sessions had times: the version 2 layout, built by hand.
    #[test]
    fn a_version_2_snapshot_loads_with_sessions_that_have_no_time_yet() {
        #[derive(Serialize)]
        struct V2<'a> {
            metadata: &'a SnapshotMetadata,
            data: HashMap<String, Vec<u8>>,
            sessions: BTreeMap<u64, (u64, BTreeSet<u64>, u64)>,
        }
        let payload = encoding::to_vec(&V2 {
            metadata: &metadata(9, 3),
            data: HashMap::from([("alpha".to_string(), b"1".to_vec())]),
            sessions: BTreeMap::from([(4, (2, BTreeSet::from([2, 3]), 8))]),
        })
        .unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&2u32.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);

        let (loaded, mut store) = decode_snapshot(&bytes).unwrap();
        assert_eq!(loaded, metadata(9, 3));
        assert_eq!(store.get("alpha"), Some(b"1".to_vec()));
        assert_eq!(store.clock_ms(), 0);
        let session = store.session(4).unwrap();
        assert_eq!((session.floor, session.last_used), (2, 8));
        assert_eq!(session.applied, BTreeSet::from([2, 3]));
        assert_eq!(session.last_active_ms, None);
        // The first timed entry starts its idle count instead of closing it at once.
        store.apply_entry(
            10,
            &Command::Timed {
                now_ms: 1_700_000_000_000,
                idle_timeout_ms: 60_000,
                command: Box::new(Command::NoOp),
            },
        );
        assert_eq!(
            store.session(4).unwrap().last_active_ms,
            Some(1_700_000_000_000)
        );
        // And a store written now reads back the same, clock and times included.
        let (_, again) = decode_snapshot(&encode_snapshot(&loaded, &store).unwrap()).unwrap();
        assert_eq!(again.clock_ms(), store.clock_ms());
        assert_eq!(again.session(4), store.session(4));
    }

    /// A snapshot written before transactions existed: the version 3 layout, built by hand.
    #[test]
    fn a_version_3_snapshot_loads_with_its_clock_and_sessions() {
        type SessionV3 = (u64, BTreeSet<u64>, u64, Option<u64>);
        #[derive(Serialize)]
        struct V3<'a> {
            metadata: &'a SnapshotMetadata,
            data: HashMap<String, Vec<u8>>,
            sessions: BTreeMap<u64, SessionV3>,
            clock_ms: u64,
        }
        let payload = encoding::to_vec(&V3 {
            metadata: &metadata(9, 3),
            data: HashMap::from([("alpha".to_string(), b"1".to_vec())]),
            sessions: BTreeMap::from([
                (4, (2, BTreeSet::from([2, 3]), 8, Some(1_000))),
                (5, (1, BTreeSet::new(), 5, None)),
            ]),
            clock_ms: 2_000,
        })
        .unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);

        let (loaded, store) = decode_snapshot(&bytes).unwrap();
        assert_eq!(loaded, metadata(9, 3));
        assert_eq!(store.get("alpha"), Some(b"1".to_vec()));
        assert_eq!(store.clock_ms(), 2_000);
        assert_eq!(
            store.session(4),
            Some(&ClientSession {
                floor: 2,
                applied: BTreeSet::from([2, 3]),
                last_used: 8,
                last_active_ms: Some(1_000),
                refused: BTreeMap::new(),
            })
        );
        assert_eq!(store.session(5).unwrap().last_active_ms, None);
    }

    /// A snapshot written before keys could expire: the version 4 layout, built by hand.
    #[test]
    fn a_version_4_snapshot_loads_with_keys_that_do_not_expire() {
        type SessionV4 = (u64, BTreeSet<u64>, u64, Option<u64>, BTreeMap<u64, u32>);
        #[derive(Serialize)]
        struct V4<'a> {
            metadata: &'a SnapshotMetadata,
            data: HashMap<String, Vec<u8>>,
            sessions: BTreeMap<u64, SessionV4>,
            clock_ms: u64,
        }
        let refused = BTreeMap::from([(4, 1)]);
        let payload = encoding::to_vec(&V4 {
            metadata: &metadata(9, 3),
            data: HashMap::from([
                ("alpha".to_string(), b"1".to_vec()),
                ("beta".to_string(), b"2".to_vec()),
            ]),
            sessions: BTreeMap::from([(
                4,
                (2, BTreeSet::from([2, 3]), 8, Some(1_000), refused.clone()),
            )]),
            clock_ms: 2_000,
        })
        .unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);

        let (loaded, store) = decode_snapshot(&bytes).unwrap();
        assert_eq!(loaded, metadata(9, 3));
        assert_eq!(store.get("alpha"), Some(b"1".to_vec()));
        assert_eq!(store.get("beta"), Some(b"2".to_vec()));
        assert_eq!((store.clock_ms(), store.expiring_count()), (2_000, 0));
        assert_eq!(store.session(4).unwrap().refused, refused);
    }

    #[test]
    fn when_keys_expire_is_in_the_snapshot() {
        let mut store = state();
        let expiring = |key: &str| Command::ExpiringTransaction {
            transaction: crate::Transaction {
                checks: Vec::new(),
                writes: vec![crate::Write {
                    key: key.into(),
                    value: Some(b"v".to_vec()),
                }],
            },
            expires_at_ms: BTreeMap::from([(0, 5_000)]),
        };
        store.apply(&expiring("lease"));
        let frozen = store.freeze();
        store.apply(&expiring("later"));
        let dir = TestDir::new();
        PreparedSnapshot::write(&dir.path(), &metadata(9, 3), &frozen)
            .unwrap()
            .adopt(&dir.path())
            .unwrap();
        let (_, mut loaded) = load_snapshot(dir.path()).unwrap().unwrap();
        assert!(!loaded.has_expired(4_999) && loaded.has_expired(5_000));
        assert_eq!(loaded.expiring_count(), 1);
        loaded.apply(&Command::ExpireKeys { now_ms: 5_000 });
        assert_eq!(loaded.get("lease"), None);
        assert_eq!(loaded.len(), 2);
    }

    #[test]
    fn a_file_that_is_not_a_snapshot_is_refused() {
        let dir = TestDir::new();
        std::fs::write(
            dir.path(),
            b"definitely not a snapshot, but longer than a header",
        )
        .unwrap();
        assert!(matches!(
            load_snapshot(dir.path()),
            Err(SnapshotError::BadMagic)
        ));
        std::fs::write(dir.path(), b"tiny").unwrap();
        assert!(matches!(
            load_snapshot(dir.path()),
            Err(SnapshotError::BadMagic)
        ));
    }

    #[test]
    fn a_flipped_bit_in_the_payload_is_caught_by_the_checksum() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(7, 1), &state()).unwrap();
        let mut bytes = std::fs::read(dir.path()).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        std::fs::write(dir.path(), &bytes).unwrap();
        assert!(matches!(
            load_snapshot(dir.path()),
            Err(SnapshotError::ChecksumMismatch)
        ));
    }

    #[test]
    fn a_file_cut_short_is_reported_as_truncated_not_decoded() {
        let dir = TestDir::new();
        save_snapshot(dir.path(), metadata(7, 1), &state()).unwrap();
        let bytes = std::fs::read(dir.path()).unwrap();
        std::fs::write(dir.path(), &bytes[..bytes.len() - 5]).unwrap();
        assert!(matches!(
            load_snapshot(dir.path()),
            Err(SnapshotError::Truncated { .. })
        ));
    }

    #[test]
    fn encoded_bytes_decode_to_what_was_encoded() {
        let bytes = encode_snapshot(&metadata(9, 2), &state()).unwrap();
        let (loaded, store) = decode_snapshot(&bytes).unwrap();
        assert_eq!(loaded, metadata(9, 2));
        assert_eq!(store.len(), 2);
    }

    #[test]
    fn the_metadata_can_be_read_without_decoding_the_state() {
        let bytes = encode_snapshot(&metadata(9, 2), &state()).unwrap();
        assert_eq!(peek_snapshot_metadata(&bytes).unwrap(), metadata(9, 2));
    }

    #[test]
    fn peeking_checks_integrity_like_decoding_does() {
        let mut bytes = encode_snapshot(&metadata(9, 2), &state()).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x40;
        assert!(matches!(
            peek_snapshot_metadata(&bytes),
            Err(SnapshotError::ChecksumMismatch)
        ));
        assert!(matches!(
            decode_snapshot(&bytes),
            Err(SnapshotError::ChecksumMismatch)
        ));
        assert!(matches!(
            decode_snapshot(&bytes[..10]),
            Err(SnapshotError::BadMagic)
        ));
    }

    #[test]
    fn received_bytes_written_to_disk_load_as_a_snapshot() {
        let dir = TestDir::new();
        let bytes = encode_snapshot(&metadata(12, 3), &state()).unwrap();
        write_snapshot_bytes(dir.path(), &bytes).unwrap();
        assert_eq!(
            std::fs::read(dir.path()).unwrap(),
            bytes,
            "byte for byte what was received"
        );
        let (loaded, _) = load_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(loaded.last_included_index, 12);
    }
}
