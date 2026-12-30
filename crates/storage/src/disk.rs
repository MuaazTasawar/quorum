//! The keys and values held in a database file on the disk, so that there can be far more of them
//! than fits in memory.
//!
//! The file always holds the state exactly as it was at one entry of the log, the last
//! **checkpoint**, together with the client sessions, the clock and the membership at that entry.
//! What was written since is in memory, in layers on top of it, and in the log. A checkpoint
//! writes those layers to the file in one step that a crash cannot cut in half; only then may the
//! log before it be discarded. So a crash costs nothing but reading the log since the last
//! checkpoint again, and a node that starts does not read the data at all.
//!
//! The file is written by [redb](https://docs.rs/redb), which keeps the data in a B-tree and
//! never overwrites what a reader may still be looking at. A checkpoint and any number of readers
//! therefore work at the same time, each reader on the state as it was when it began.
//!
//! Which file is the current one is written in the snapshot file, whose place in the storage
//! directory it takes (see [`crate::snapshot`]). A state received from the leader goes to a new
//! file, and becomes the node's own when the name there is replaced.

use crate::checksum::Crc32;
use crate::cluster_version::CLUSTER_VERSION;
use crate::kv_store::{not_raised, ClientSession, KvStore};
use crate::listing::{self, Entry, Listing, Page, Stored};
use crate::ordered_file::OrderedFile;
use crate::snapshot::{DecodedState, SnapshotError, SnapshotMetadata};
use redb::{
    Database, Durability, ReadOnlyTable, ReadTransaction, ReadableDatabase, ReadableTable,
    ReadableTableMetadata, TableDefinition,
};
use serde::ser::{Error as _, SerializeMap};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::OpenOptions;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// CRC-32 of the rest and the key (4), when it expires (8), the value.
const DATA: TableDefinition<&str, &[u8]> = TableDefinition::new("data");
/// The keys that expire, by when. Always agrees with `DATA`.
const EXPIRING: TableDefinition<(u64, &str), ()> = TableDefinition::new("expiring");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
/// In `META`: the [`Checkpointed`] state that goes with the data.
const STATE: &str = "state";
/// In `META`: the version of all of this, so that a later one can change it.
const FORMAT: &str = "format";
const FORMAT_VERSION: u32 = 2;
/// Like version 2, but without a [`VERSION`]. This is what is written until the cluster version is
/// raised: a node must be able to go back to the build it had before.
const FORMAT_WITHOUT_VERSION: u32 = 1;
/// In `META`: the cluster version, with a checksum before it.
const VERSION: &str = "cluster version";

const VALUE_HEADER: usize = 4 + 8;

/// A checkpoint is due once this much was written since the last one, however few entries it
/// took: it is held in memory until then.
pub const CHECKPOINT_BYTES: usize = 64 << 20;
/// While the disk cannot keep up with this much waiting to be written, no more entries are
/// applied or taken, which in turn holds back the clients. The log holds the same once more, so
/// this counts twice in what a node needs.
pub const MAX_UNSAVED_BYTES: usize = 128 << 20;
/// About what a key costs in memory besides its own bytes and the value's.
const KEY_OVERHEAD: usize = 100;

/// How much is written to a new file between two commits.
const IMPORT_BATCH_BYTES: usize = 32 << 20;
/// How many keys that expired are looked up in the file at once.
const EXPIRED_BATCH: usize = 1000;

const FILE_PREFIX: &str = "data-";
const FILE_EXTENSION: &str = ".redb";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskOptions {
    /// The most memory the database uses to hold parts of the file.
    pub cache_bytes: usize,
    /// Reads the whole file when the node starts and compares it with its checksums.
    pub check_on_open: bool,
}

pub const DEFAULT_CACHE_BYTES: usize = 256 << 20;

impl Default for DiskOptions {
    fn default() -> Self {
        Self {
            cache_bytes: DEFAULT_CACHE_BYTES,
            check_on_open: false,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DiskError {
    #[error("the data file: {0}")]
    Database(Box<redb::Error>),
    #[error("the data file: {0}")]
    Io(#[from] std::io::Error),
    #[error("the data file is damaged: {0}")]
    Damaged(String),
    #[error("the data file has format version {0}, which this build does not know; it was probably written by a newer release")]
    UnsupportedVersion(u32),
    #[error(
        "the data file is of a cluster at version {found}, and this build supports versions up to \
         {supported}: start this node with a newer release"
    )]
    NewerCluster { found: u32, supported: u32 },
    #[error("encode/decode error in the data file: {0}")]
    Codec(#[from] encoding::Error),
}

/// Every error of the database becomes the same one.
macro_rules! from_redb {
    ($($error:ty),*) => {$(
        impl From<$error> for DiskError {
            fn from(e: $error) -> Self {
                Self::Database(Box::new(e.into()))
            }
        }
    )*};
}
from_redb!(
    redb::DatabaseError,
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    redb::SetDurabilityError
);

/// The part of the state that is not keys and values, as of the checkpoint.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Checkpointed {
    /// `None` until the first checkpoint: an empty state, before any entry.
    metadata: Option<SnapshotMetadata>,
    sessions: BTreeMap<u64, Arc<ClientSession>>,
    clock_ms: u64,
    /// The size of all keys and values in a snapshot file.
    data_bytes: u64,
    /// Beside the rest rather than in it: see [`VERSION`].
    #[serde(skip)]
    cluster_version: u32,
}

/// How many keys there are and how large they are, as of the last checkpoint.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Totals {
    pub(crate) keys: u64,
    pub(crate) expiring: u64,
    pub(crate) data_bytes: u64,
}

/// A database file, open. Deleted when it is no longer used, unless it is [kept](Self::keep).
#[derive(Debug)]
pub(crate) struct DataFile {
    /// `None` only while it is dropped.
    db: Option<Database>,
    path: PathBuf,
    keep: AtomicBool,
}

impl Drop for DataFile {
    fn drop(&mut self) {
        self.db = None; // closed before it is deleted
        if !self.keep.load(Ordering::Acquire) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl DataFile {
    fn open(path: PathBuf, options: DiskOptions, new: bool) -> Result<Self, DiskError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(new)
            .open(&path)?;
        // From here on a failure deletes a file that was just made, and leaves another alone.
        let mut data_file = Self {
            db: None,
            path,
            keep: AtomicBool::new(!new),
        };
        if !new && file.metadata()?.len() == 0 {
            // The database would take it for a new one, and the node start with nothing.
            return Err(DiskError::Damaged("it is empty".into()));
        }
        let db = Database::builder()
            .set_cache_size(options.cache_bytes)
            .set_check_integrity_on_open(options.check_on_open && !new)
            .create_with_backend(OrderedFile::new(file))?;
        data_file.db = Some(db);
        Ok(data_file)
    }

    /// A new file in `dir`, holding an empty state.
    fn create(dir: &Path, options: DiskOptions) -> Result<Self, DiskError> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let file = loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("{FILE_PREFIX}{}-{n}{FILE_EXTENSION}", std::process::id());
            match Self::open(dir.join(name), options, true) {
                Err(DiskError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                file => break file?,
            }
        };
        let txn = file.begin_write(Durability::Immediate)?;
        {
            txn.open_table(DATA)?;
            txn.open_table(EXPIRING)?;
            write_state(&mut txn.open_table(META)?, &Checkpointed::default())?;
        }
        txn.commit()?;
        crate::hard_state::sync_parent_dir(&file.path)?;
        Ok(file)
    }

    fn db(&self) -> &Database {
        self.db.as_ref().expect("closed only when dropped")
    }

    fn begin_write(&self, durability: Durability) -> Result<redb::WriteTransaction, DiskError> {
        let mut txn = self.db().begin_write()?;
        txn.set_durability(durability)?;
        // Without this the whole file is read again after a crash, however large it is.
        txn.set_quick_repair(matches!(durability, Durability::Immediate));
        Ok(txn)
    }

    /// The file is the node's own from now on: it is not deleted when it is closed.
    pub(crate) fn keep(&self) {
        self.keep.store(true, Ordering::Release);
    }

    /// The file has been replaced: it is deleted as soon as nobody reads it any more.
    pub(crate) fn retire(&self) {
        self.keep.store(false, Ordering::Release);
    }

    pub(crate) fn name(&self) -> String {
        let name = self.path.file_name().unwrap_or_default();
        name.to_string_lossy().into_owned()
    }
}

/// Deletes the database files in `dir` other than `current`: what a node left behind that died
/// while it was filling a new one, or before it could delete the old.
pub(crate) fn remove_other_files(dir: &Path, current: Option<&str>) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let ours = name.starts_with(FILE_PREFIX) && name.ends_with(FILE_EXTENSION);
        if ours && Some(name.as_ref()) != current {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn checksum(key: &str, rest: &[u8]) -> [u8; 4] {
    let mut crc = Crc32::new();
    crc.update(key.as_bytes());
    crc.update(rest);
    crc.finish().to_le_bytes()
}

fn encode_value(key: &str, stored: &Stored) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(VALUE_HEADER + stored.value.len());
    encoded.extend_from_slice(&[0; 4]);
    encoded.extend_from_slice(&stored.expires_at_ms.to_le_bytes());
    encoded.extend_from_slice(&stored.value);
    let crc = checksum(key, &encoded[4..]);
    encoded[..4].copy_from_slice(&crc);
    encoded
}

/// When an encoded value expires and how long it is. Does not check it.
fn value_header(encoded: &[u8]) -> Option<(u64, usize)> {
    let expires = encoded.get(4..VALUE_HEADER)?;
    let expires = u64::from_le_bytes(expires.try_into().ok()?);
    Some((expires, encoded.len() - VALUE_HEADER))
}

fn decode_value(key: &str, encoded: &[u8]) -> Result<Stored, DiskError> {
    let intact = encoded.len() >= VALUE_HEADER && encoded[..4] == checksum(key, &encoded[4..]);
    let (Some((expires_at_ms, _)), true) = (value_header(encoded), intact) else {
        return Err(DiskError::Damaged(format!("the value of key {key:?}")));
    };
    Ok(Stored {
        value: encoded[VALUE_HEADER..].to_vec(),
        expires_at_ms,
    })
}

fn encode_state(state: &Checkpointed) -> Result<Vec<u8>, DiskError> {
    let encoded = encoding::to_vec(state)?;
    Ok([&checksum(STATE, &encoded)[..], &encoded].concat())
}

/// Writes the state beside the data, in the format that goes with its cluster version.
fn write_state(
    meta: &mut redb::Table<&'static str, &'static [u8]>,
    state: &Checkpointed,
) -> Result<(), DiskError> {
    let format = if not_raised(&state.cluster_version) {
        FORMAT_WITHOUT_VERSION
    } else {
        let version = state.cluster_version.to_le_bytes();
        let checked = [checksum(VERSION, &version), version].concat();
        meta.insert(VERSION, checked.as_slice())?;
        FORMAT_VERSION
    };
    meta.insert(FORMAT, format.to_le_bytes().as_slice())?;
    meta.insert(STATE, encode_state(state)?.as_slice())?;
    Ok(())
}

fn decode_version(encoded: &[u8]) -> Result<u32, DiskError> {
    let intact = encoded.len() == 8 && encoded[..4] == checksum(VERSION, &encoded[4..]);
    if !intact {
        return Err(DiskError::Damaged("the cluster version".into()));
    }
    let found = u32::from_le_bytes(encoded[4..].try_into().expect("4 bytes"));
    if found > CLUSTER_VERSION {
        return Err(DiskError::NewerCluster {
            found,
            supported: CLUSTER_VERSION,
        });
    }
    Ok(found)
}

fn decode_state(encoded: &[u8]) -> Result<Checkpointed, DiskError> {
    match encoded.split_at_checked(4) {
        Some((crc, rest)) if crc == checksum(STATE, rest) => Ok(encoding::from_slice(rest)?),
        _ => Err(DiskError::Damaged("the state beside the data".into())),
    }
}

/// What a key and its value take in a snapshot file.
fn size_in_snapshot(key: &str, value_len: usize) -> u64 {
    (8 + key.len() + 8 + value_len + 8) as u64
}

/// The file as it was at one moment, for as long as this exists.
struct View {
    data: ReadOnlyTable<&'static str, &'static [u8]>,
    txn: ReadTransaction,
    // Last, so that the file is closed (and deleted, if it is to be) after the readers are gone.
    _file: Arc<DataFile>,
}

impl std::fmt::Debug for View {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("View").field(&self._file.path).finish()
    }
}

impl View {
    fn of(file: &Arc<DataFile>) -> Result<Self, DiskError> {
        let txn = file.db().begin_read()?;
        Ok(Self {
            data: txn.open_table(DATA)?,
            txn,
            _file: file.clone(),
        })
    }

    fn state(&self) -> Result<Checkpointed, DiskError> {
        let meta = self.txn.open_table(META)?;
        let damaged = || DiskError::Damaged("it lacks its state".into());
        let format = meta.get(FORMAT)?.ok_or_else(damaged)?;
        let format = u32::from_le_bytes(format.value().try_into().map_err(|_| damaged())?);
        let cluster_version = match format {
            FORMAT_WITHOUT_VERSION => 0,
            FORMAT_VERSION => decode_version(meta.get(VERSION)?.ok_or_else(damaged)?.value())?,
            _ => return Err(DiskError::UnsupportedVersion(format)),
        };
        let state = meta.get(STATE)?.ok_or_else(damaged)?;
        let mut state = decode_state(state.value())?;
        state.cluster_version = cluster_version;
        Ok(state)
    }

    fn get(&self, key: &str) -> Result<Option<Stored>, DiskError> {
        let found = self.data.get(key)?;
        found.map(|v| decode_value(key, v.value())).transpose()
    }

    fn range<'s, 'a>(
        &'s self,
        range: (Bound<&str>, Bound<&str>),
    ) -> Result<impl Iterator<Item = Result<Entry<'a>, DiskError>> + use<'s, 'a>, DiskError> {
        Ok(self.data.range(range)?.map(|entry| {
            let (key, value) = entry?;
            let stored = decode_value(key.value(), value.value())?;
            Ok((Cow::Owned(key.value().to_string()), Cow::Owned(stored)))
        }))
    }
}

/// Keys written since some moment, on top of what was there.
#[derive(Debug, Default)]
struct Layer {
    /// Written (`Some`) or deleted (`None`).
    entries: BTreeMap<String, Option<Stored>>,
    /// The keys in `entries` that expire, soonest first.
    expiring: BTreeSet<(u64, String)>,
    bytes: usize,
}

impl Layer {
    fn write(&mut self, key: &str, written: Option<Stored>) {
        let size = |stored: &Option<Stored>| stored.as_ref().map_or(0, |s| s.value.len());
        let expires = |stored: &Option<Stored>| stored.as_ref().map_or(0, |s| s.expires_at_ms);
        let expires_at_ms = expires(&written);
        self.bytes += size(&written);
        match self.entries.insert(key.to_string(), written) {
            None => self.bytes += key.len() + KEY_OVERHEAD,
            Some(previous) => {
                self.bytes -= size(&previous);
                if expires(&previous) > 0 {
                    self.expiring.remove(&(expires(&previous), key.to_string()));
                }
            }
        }
        if expires_at_ms > 0 {
            self.expiring.insert((expires_at_ms, key.to_string()));
        }
    }
}

type Change<'a> = (&'a str, Option<&'a Stored>);

/// What `layers` (oldest first) come to together, in key order from the start of `range`: of a key in
/// several of them, the newest counts.
fn changes<'a>(
    layers: impl IntoIterator<Item = &'a Layer>,
    range: (Bound<&str>, Bound<&str>),
) -> impl Iterator<Item = Change<'a>> {
    let mut layers: Vec<_> = layers
        .into_iter()
        .map(|layer| layer.entries.range::<str, _>(range).peekable())
        .collect();
    std::iter::from_fn(move || {
        let peeked = layers.iter_mut().filter_map(|layer| layer.peek());
        let key = peeked.map(|(key, _)| *key).min()?;
        let mut newest = None;
        for layer in &mut layers {
            newest = layer.next_if(|(next, _)| *next == key).or(newest);
        }
        newest.map(|(key, stored)| (key.as_str(), stored.as_ref()))
    })
}

const EVERYTHING: (Bound<&str>, Bound<&str>) = (Bound::Unbounded, Bound::Unbounded);

/// Keys that expired, read from the file or a layer some at a time, soonest first. Some may have
/// been written again since; each is looked at once.
#[derive(Debug, Default)]
struct Due {
    next: VecDeque<(u64, String)>,
    /// Everything up to here was read.
    read_through: Option<(u64, String)>,
}

impl Due {
    /// The first that is due by `now_ms` and still `counts`. `read` gives up to
    /// [`EXPIRED_BATCH`] that are due, after the one it is given.
    fn first(
        &mut self,
        now_ms: u64,
        counts: impl Fn(&str) -> bool,
        mut read: impl FnMut(Option<&(u64, String)>) -> Result<Vec<(u64, String)>, DiskError>,
    ) -> Result<Option<(u64, String)>, DiskError> {
        loop {
            while let Some((at, key)) = self.next.front() {
                if counts(key) {
                    return Ok((*at <= now_ms).then(|| (*at, key.clone())));
                }
                self.next.pop_front();
            }
            self.next = read(self.read_through.as_ref())?.into();
            match self.next.back() {
                Some(last) => self.read_through = Some(last.clone()),
                None => return Ok(None),
            }
        }
    }
}

/// A layer that is not written to any more, waiting to be part of a checkpoint.
#[derive(Debug)]
struct Frozen {
    layer: Arc<Layer>,
    due: Due,
}

/// The keys and values: the file, and on top of it what was written since the last checkpoint.
#[derive(Debug)]
pub(crate) struct DiskData {
    file: Arc<DataFile>,
    totals: Totals,
    due: Due,
    /// Oldest first.
    frozen: Vec<Frozen>,
    active: Layer,
}

impl DiskData {
    fn new(file: DataFile) -> Result<(Self, Checkpointed), DiskError> {
        let file = Arc::new(file);
        let view = View::of(&file)?;
        let state = view.state()?;
        let totals = Totals {
            keys: view.data.len()?,
            expiring: view.txn.open_table(EXPIRING)?.len()?,
            data_bytes: state.data_bytes,
        };
        let data = Self {
            file,
            totals,
            due: Due::default(),
            frozen: Vec::new(),
            active: Layer::default(),
        };
        Ok((data, state))
    }

    pub(crate) fn file(&self) -> &Arc<DataFile> {
        &self.file
    }

    pub(crate) fn totals(&self) -> Totals {
        self.totals
    }

    /// The size of the file in bytes.
    pub(crate) fn file_bytes(&self) -> u64 {
        std::fs::metadata(&self.file.path).map_or(0, |m| m.len())
    }

    /// What is only in memory (and in the log), in bytes.
    pub(crate) fn unsaved_bytes(&self) -> usize {
        self.active.bytes + self.frozen.iter().map(|f| f.layer.bytes).sum::<usize>()
    }

    fn layers(&self) -> impl DoubleEndedIterator<Item = &Layer> {
        let frozen = self.frozen.iter().map(|f| f.layer.as_ref());
        frozen.chain([&self.active])
    }

    pub(crate) fn write(&mut self, key: &str, written: Option<Stored>) {
        self.active.write(key, written);
    }

    /// What the layers say about a key; `None`: nothing, the file decides.
    fn changed(&self, key: &str) -> Option<Option<&Stored>> {
        let mut newest_first = self.layers().rev();
        newest_first
            .find_map(|layer| layer.entries.get(key))
            .map(Option::as_ref)
    }

    pub(crate) fn get(&self, key: &str) -> Result<Option<Vec<u8>>, DiskError> {
        self.begin_get(key)?.finish()
    }

    /// Looks a key up as far as that is possible without the disk.
    pub(crate) fn begin_get(&self, key: &str) -> Result<Reading<Option<Vec<u8>>>, DiskError> {
        if let Some(changed) = self.changed(key) {
            return Ok(Reading::Done(changed.map(|stored| stored.value.clone())));
        }
        let (view, key) = (View::of(&self.file)?, key.to_string());
        Ok(Reading::OnDisk(Box::new(move || {
            Ok(view.get(&key)?.map(|stored| stored.value))
        })))
    }

    pub(crate) fn begin_list(&self, listing: &Listing) -> Result<Reading<Page>, DiskError> {
        // What the layers can contribute: as much as fills a page if the file has nothing.
        // Anything after that cannot be in it.
        let mut changed: Vec<(String, Option<Stored>)> = Vec::new();
        let (mut keys, mut bytes) = (0, 0);
        for (key, stored) in changes(self.layers(), listing.range()) {
            if !key.starts_with(&listing.prefix) {
                break;
            }
            changed.push((key.to_string(), stored.cloned()));
            if let Some(stored) = stored {
                keys += 1;
                bytes += key.len();
                if listing.values {
                    bytes += stored.value.len();
                }
                if keys > listing.limit || (keys > 1 && bytes > listing.max_bytes) {
                    break;
                }
            }
        }
        let (view, listing) = (View::of(&self.file)?, listing.clone());
        Ok(Reading::OnDisk(Box::new(move || {
            let changed = changed.iter().map(|(k, s)| (k.as_str(), s.as_ref()));
            let entries = listing::merged(view.range(listing.range())?, changed);
            listing::page(entries, &listing)
        })))
    }

    /// The key that expired first, if one has by `now_ms`.
    pub(crate) fn first_expired(&mut self, now_ms: u64) -> Result<Option<String>, DiskError> {
        let Self {
            file,
            totals,
            due,
            frozen,
            active,
        } = self;
        let mut first = active.expiring.first().cloned();
        for i in (0..frozen.len()).rev() {
            // Of a key written again since, only the newest expiry counts.
            let (this, newer) = frozen[i..].split_first_mut().expect("i is in it");
            let layer = this.layer.clone();
            let found = this.due.first(
                now_ms,
                |key| {
                    let mut newer = newer.iter().map(|f| f.layer.as_ref());
                    !active.entries.contains_key(key)
                        && !newer.any(|layer| layer.entries.contains_key(key))
                },
                |after| {
                    let from = after.map_or(Bound::Unbounded, |a| Bound::Excluded(a.clone()));
                    let next = layer.expiring.range((from, Bound::Unbounded));
                    let due = next.take_while(|(at, _)| *at <= now_ms);
                    Ok(due.take(EXPIRED_BATCH).cloned().collect())
                },
            )?;
            first = earlier(first, found);
        }
        if totals.expiring > 0 {
            let found = due.first(
                now_ms,
                |key| {
                    let mut layers = frozen.iter().map(|f| f.layer.as_ref());
                    !active.entries.contains_key(key)
                        && !layers.any(|layer| layer.entries.contains_key(key))
                },
                |after| {
                    let table = file.db().begin_read()?.open_table(EXPIRING)?;
                    let from = match after {
                        Some((at, key)) => Bound::Excluded((*at, key.as_str())),
                        None => Bound::Unbounded,
                    };
                    let to = Bound::Excluded((now_ms.saturating_add(1), ""));
                    let mut found = Vec::new();
                    for entry in table.range((from, to))?.take(EXPIRED_BATCH) {
                        let (entry, _) = entry?;
                        let (at, key) = entry.value();
                        found.push((at, key.to_string()));
                    }
                    Ok(found)
                },
            )?;
            first = earlier(first, found);
        }
        Ok(first.filter(|(at, _)| *at <= now_ms).map(|(_, key)| key))
    }

    /// The data as it is now, which later writes leave alone.
    pub(crate) fn freeze(&mut self) -> Result<FrozenData, DiskError> {
        if !self.active.entries.is_empty() {
            self.frozen.push(Frozen {
                layer: Arc::new(std::mem::take(&mut self.active)),
                due: Due::default(),
            });
        }
        Ok(FrozenData {
            view: View::of(&self.file)?,
            layers: self.frozen.iter().map(|f| f.layer.clone()).collect(),
        })
    }

    /// The layers of a checkpoint are in the file: they are not needed on top of it any more.
    /// Returns them, because freeing them takes a while.
    pub(crate) fn checkpointed(&mut self, saved: &Saved) -> impl Send + 'static {
        self.totals = saved.totals;
        // The file holds other keys now: look again from the start.
        self.due = Due::default();
        let layers = self.frozen.drain(..saved.layers.min(self.frozen.len()));
        layers.map(|f| f.layer).collect::<Vec<_>>()
    }

    /// Everything, layers included, to be encoded from here.
    pub(crate) fn with_everything<T>(
        &self,
        f: impl FnOnce(&Everything) -> T,
    ) -> Result<T, DiskError> {
        let view = View::of(&self.file)?;
        Ok(f(&Everything {
            view: &view,
            layers: self.layers().collect(),
        }))
    }
}

fn earlier(a: Option<(u64, String)>, b: Option<(u64, String)>) -> Option<(u64, String)> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The answer to a read, or what is left to do for it: a read of the disk, which takes a while
/// and is better not done by the thread that keeps the node going. It gives the answer as of the
/// moment the read began, whatever was written since.
pub enum Reading<T> {
    Done(T),
    OnDisk(Box<dyn FnOnce() -> Result<T, DiskError> + Send>),
}

impl<T: 'static> Reading<T> {
    pub fn map<U>(self, f: impl FnOnce(T) -> U + Send + 'static) -> Reading<U> {
        match self {
            Reading::Done(value) => Reading::Done(f(value)),
            Reading::OnDisk(read) => Reading::OnDisk(Box::new(move || Ok(f(read()?)))),
        }
    }

    pub fn finish(self) -> Result<T, DiskError> {
        match self {
            Reading::Done(value) => Ok(value),
            Reading::OnDisk(read) => read(),
        }
    }
}

/// The data as it was at one moment.
#[derive(Debug)]
pub(crate) struct FrozenData {
    view: View,
    layers: Vec<Arc<Layer>>,
}

impl FrozenData {
    pub(crate) fn everything(&self) -> Everything<'_> {
        Everything {
            view: &self.view,
            layers: self.layers.iter().map(Arc::as_ref).collect(),
        }
    }
}

/// All keys and values at one moment, read from the disk as they are encoded: as a map, exactly
/// like the one in memory.
pub(crate) struct Everything<'a> {
    view: &'a View,
    layers: Vec<&'a Layer>,
}

impl Everything<'_> {
    fn len(&self) -> Result<u64, DiskError> {
        let mut len = self.view.data.len()?;
        for (key, stored) in changes(self.layers.iter().copied(), EVERYTHING) {
            match (self.view.data.get(key)?.is_some(), stored.is_some()) {
                (false, true) => len += 1,
                (true, false) => len -= 1,
                _ => {}
            }
        }
        Ok(len)
    }
}

impl Serialize for Everything<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let len = self.len().map_err(S::Error::custom)?;
        let mut map = serializer.serialize_map(Some(len as usize))?;
        let data = self.view.range(EVERYTHING).map_err(S::Error::custom)?;
        let mut written = 0;
        for entry in listing::merged(data, changes(self.layers.iter().copied(), EVERYTHING)) {
            let (key, stored) = entry.map_err(S::Error::custom)?;
            map.serialize_entry(key.as_ref(), stored.as_ref())?;
            written += 1;
        }
        if written != len {
            let found = format!("the data file is damaged: {written} keys instead of {len}");
            return Err(S::Error::custom(found));
        }
        map.end()
    }
}

/// Everything a checkpoint writes, as it was when the store was frozen for it. Can be sent to
/// another thread.
#[derive(Debug)]
pub struct Checkpoint {
    pub(crate) file: Arc<DataFile>,
    pub(crate) data: FrozenData,
    pub(crate) sessions: BTreeMap<u64, Arc<ClientSession>>,
    pub(crate) clock_ms: u64,
    pub(crate) cluster_version: u32,
}

/// A checkpoint is on the disk.
#[derive(Debug)]
pub struct Saved {
    layers: usize,
    totals: Totals,
}

impl Checkpoint {
    /// Brings the file up to `metadata`, the entry the store was frozen at. When this returns,
    /// it is safe on the disk; if it fails, or the machine dies, the file is as it was.
    pub fn write(self, metadata: &SnapshotMetadata) -> Result<Saved, DiskError> {
        let Checkpoint { file, data, .. } = &self;
        let mut state = data.view.state()?;
        let txn = file.begin_write(Durability::Immediate)?;
        let totals = {
            let mut table = txn.open_table(DATA)?;
            let mut expiring = txn.open_table(EXPIRING)?;
            for (key, stored) in changes(data.layers.iter().map(Arc::as_ref), EVERYTHING) {
                let previous = match stored {
                    Some(stored) => {
                        state.data_bytes += size_in_snapshot(key, stored.value.len());
                        table.insert(key, encode_value(key, stored).as_slice())?
                    }
                    None => table.remove(key)?,
                };
                let previous = previous.map(|value| value_header(value.value()));
                let expires_at_ms = stored.map_or(0, |stored| stored.expires_at_ms);
                if let Some((previously, len)) = previous.flatten() {
                    state.data_bytes = state.data_bytes.saturating_sub(size_in_snapshot(key, len));
                    if previously > 0 && previously != expires_at_ms {
                        expiring.remove((previously, key))?;
                    }
                }
                if expires_at_ms > 0 {
                    expiring.insert((expires_at_ms, key), ())?;
                }
            }
            state.metadata = Some(metadata.clone());
            state.sessions = self.sessions.clone();
            state.clock_ms = self.clock_ms;
            state.cluster_version = self.cluster_version;
            write_state(&mut txn.open_table(META)?, &state)?;
            Totals {
                keys: table.len()?,
                expiring: expiring.len()?,
                data_bytes: state.data_bytes,
            }
        };
        txn.commit()?;
        Ok(Saved {
            layers: data.layers.len(),
            totals,
        })
    }
}

/// The last checkpoint, whichever that is when it is read: for sending it to another node.
#[derive(Debug, Clone)]
pub struct LastCheckpoint(pub(crate) Arc<DataFile>);

/// The state at a checkpoint, encoded like the state of a store in memory.
#[derive(Serialize)]
struct CheckpointState<'a> {
    data: Everything<'a>,
    sessions: BTreeMap<u64, Arc<ClientSession>>,
    clock_ms: u64,
    #[serde(skip_serializing_if = "not_raised")]
    cluster_version: u32,
}

impl LastCheckpoint {
    /// Writes it to a snapshot file next to `path`, under a temporary name.
    pub fn write_snapshot(
        &self,
        path: &Path,
    ) -> Result<crate::snapshot::PreparedSnapshot, SnapshotError> {
        let view = View::of(&self.0)?;
        let state = view.state()?;
        let metadata = state
            .metadata
            .ok_or_else(|| DiskError::Damaged("there is no checkpoint yet".into()))?;
        let state = CheckpointState {
            data: Everything {
                view: &view,
                layers: Vec::new(),
            },
            sessions: state.sessions,
            clock_ms: state.clock_ms,
            cluster_version: state.cluster_version,
        };
        crate::snapshot::PreparedSnapshot::write_state(
            path,
            &metadata,
            &state,
            state.cluster_version,
        )
    }
}

/// Fills a new file with a state that comes in key by key.
pub(crate) struct Import {
    file: DataFile,
    batch: Vec<(String, Stored)>,
    batch_bytes: usize,
    data_bytes: u64,
}

impl Import {
    pub(crate) fn new(dir: &Path, options: DiskOptions) -> Result<Self, DiskError> {
        Ok(Self {
            file: DataFile::create(dir, options)?,
            batch: Vec::new(),
            batch_bytes: 0,
            data_bytes: 0,
        })
    }

    pub(crate) fn put(&mut self, key: String, stored: Stored) -> Result<(), DiskError> {
        self.data_bytes += size_in_snapshot(&key, stored.value.len());
        self.batch_bytes += key.len() + stored.value.len() + KEY_OVERHEAD;
        self.batch.push((key, stored));
        if self.batch_bytes >= IMPORT_BATCH_BYTES {
            // Not on the disk for certain yet: the last commit sees to all of them.
            let txn = self.file.begin_write(Durability::None)?;
            self.write_batch(&txn)?;
            txn.commit()?;
        }
        Ok(())
    }

    fn write_batch(&mut self, txn: &redb::WriteTransaction) -> Result<(), DiskError> {
        let mut data = txn.open_table(DATA)?;
        let mut expiring = txn.open_table(EXPIRING)?;
        for (key, stored) in self.batch.drain(..) {
            let key = key.as_str();
            if stored.expires_at_ms > 0 {
                expiring.insert((stored.expires_at_ms, key), ())?;
            }
            data.insert(key, encode_value(key, &stored).as_slice())?;
        }
        self.batch_bytes = 0;
        Ok(())
    }

    /// Everything has been put: makes it durable and opens it as a store. The file is deleted
    /// with the store unless that is told to [keep it](KvStore::keep_file).
    /// `rest` is the state beside the data; `None` for an empty one, before any entry.
    pub(crate) fn finish(mut self, rest: Option<DecodedState>) -> Result<KvStore, DiskError> {
        let txn = self.file.begin_write(Durability::Immediate)?;
        self.write_batch(&txn)?;
        let mut state = rest.map_or_else(Checkpointed::default, |rest| Checkpointed {
            metadata: Some(rest.metadata),
            sessions: rest.sessions,
            clock_ms: rest.clock_ms,
            data_bytes: 0,
            cluster_version: rest.cluster_version,
        });
        state.data_bytes = self.data_bytes;
        write_state(&mut txn.open_table(META)?, &state)?;
        txn.commit()?;
        Ok(open_store(self.file)?.1)
    }
}

fn open_store(file: DataFile) -> Result<(Option<SnapshotMetadata>, KvStore), DiskError> {
    let (data, state) = DiskData::new(file)?;
    let store = KvStore::on_disk(data, state.sessions, state.clock_ms, state.cluster_version);
    Ok((state.metadata, store))
}

/// Opens the database file called `name` in `dir`: the state at its last checkpoint, and where
/// that is in the log (`None`: at its very beginning).
pub(crate) fn open_file(
    dir: &Path,
    name: &str,
    options: DiskOptions,
) -> Result<(Option<SnapshotMetadata>, KvStore), DiskError> {
    open_store(DataFile::open(dir.join(name), options, false)?)
}

/// Reads the database file called `name` in `dir` into memory.
pub(crate) fn load_into_memory(
    dir: &Path,
    name: &str,
    options: DiskOptions,
) -> Result<(Option<SnapshotMetadata>, KvStore), DiskError> {
    let view = View::of(&Arc::new(DataFile::open(dir.join(name), options, false)?))?;
    let state = view.state()?;
    let mut data = BTreeMap::new();
    for entry in view.range(EVERYTHING)? {
        let (key, stored) = entry?;
        data.insert(key.into_owned(), stored.into_owned());
    }
    let store = KvStore::from_parts(data, state.sessions, state.clock_ms, state.cluster_version);
    Ok((state.metadata, store))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format_tests::{assert_as_recorded, metadata, state};

    /// What `formats.txt` says about the rest of what is on the disk holds for the data file too.
    #[test]
    fn the_data_file_is_as_before() {
        let sessions = state().sessions();
        let state = Checkpointed {
            metadata: Some(metadata()),
            sessions,
            clock_ms: 1_700_000_000_000,
            data_bytes: 77,
            cluster_version: 0,
        };
        let encoded = encode_state(&state).unwrap();
        assert_as_recorded("checkpoint", &encoded);
        assert_eq!(
            encode_state(&decode_state(&encoded).unwrap()).unwrap(),
            encoded
        );
        let stored = Stored {
            value: b"value".to_vec(),
            expires_at_ms: 1_700_000_005_000,
        };
        let encoded = encode_value("key", &stored);
        assert_as_recorded("value", &encoded);
        assert_eq!(decode_value("key", &encoded).unwrap(), stored);
    }
}
