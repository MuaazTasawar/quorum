//! A store on the disk must be told apart from one in memory by nothing but where its data is.

use crate::snapshot::{decode_snapshot, encode_snapshot, SnapshotMetadata, SNAPSHOT_FILE};
use crate::{
    decode_snapshot_file, import_snapshot_file, restore_backup, Check, Command, DataMode,
    DiskOptions, Expected, KvStore, Listing, Persistence, PreparedSnapshot, Reading, Transaction,
    Write,
};
use raft_core::{LogEntry, Membership};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const DISK: DataMode = DataMode::Disk(DiskOptions {
    cache_bytes: 8 << 20,
    check_on_open: false,
});

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let name = format!("quorum-disk-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn snapshot(&self) -> PathBuf {
        self.0.join(SNAPSHOT_FILE)
    }

    fn data_files(&self) -> Vec<PathBuf> {
        let files = std::fs::read_dir(&self.0).unwrap();
        let mut files: Vec<_> = files
            .map(|f| f.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == "redb"))
            .collect();
        files.sort();
        files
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
        membership: Membership::new([(1, "one:7000".to_string())]),
    }
}

fn put(key: &str, value: &str) -> Command {
    Command::Put {
        key: key.into(),
        value: value.as_bytes().to_vec(),
    }
}

fn listing(prefix: &str, after: Option<String>, limit: usize) -> Listing {
    Listing {
        prefix: prefix.into(),
        after,
        limit,
        max_bytes: 200,
        values: true,
    }
}

/// Everything there is to know about a state.
fn encoded(store: &KvStore) -> Vec<u8> {
    encode_snapshot(&metadata(1), store).unwrap()
}

fn checkpoint(store: &mut KvStore, index: u64) {
    let saved = store.begin_checkpoint().unwrap().write(&metadata(index));
    store.checkpointed(&saved.unwrap());
}

/// A new store on the disk, as a node that starts for the first time has it.
fn new_store(dir: &TestDir) -> KvStore {
    Persistence::open_with(&dir.0, DISK).unwrap().state
}

/// Random numbers that are the same in every run.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) % limit
    }

    fn key(&mut self) -> String {
        format!("{}/{}", ["a", "b"][self.below(2) as usize], self.below(20))
    }

    fn command(&mut self, now_ms: &mut u64) -> Command {
        *now_ms += self.below(30);
        let key = self.key();
        let value = "v".repeat(self.below(60) as usize);
        match self.below(12) {
            0..=2 => put(&key, &value),
            3 => Command::Delete { key },
            4 => Command::RegisterSession,
            5..=6 => Command::Timed {
                now_ms: *now_ms,
                idle_timeout_ms: 400,
                command: Box::new(Command::RegisterSession),
            },
            7..=8 => Command::ExpireKeys { now_ms: *now_ms },
            _ => Command::ExpiringTransaction {
                transaction: Transaction {
                    checks: vec![Check {
                        key: self.key(),
                        expected: if self.below(3) == 0 {
                            Expected::Absent
                        } else {
                            Expected::Present
                        },
                    }],
                    writes: vec![
                        Write {
                            key,
                            value: Some(value.into_bytes()),
                        },
                        Write {
                            key: format!("c/{}", self.below(5)),
                            value: (self.below(2) == 0).then(Vec::new),
                        },
                    ],
                },
                expires_at_ms: [(0, *now_ms + self.below(300) + 1)].into(),
            },
        }
    }
}

/// Whatever is applied, and whenever a checkpoint begins, ends or is lost in a crash, a store on
/// the disk answers and encodes like one in memory.
#[test]
fn a_store_on_the_disk_does_what_one_in_memory_does() {
    for seed in 1..=12 {
        let dir = TestDir::new();
        let mut random = Random(0x9E37_79B9_7F4A_7C15u64.wrapping_mul(seed));
        let mut memory = KvStore::new();
        let mut disk = new_store(&dir);
        let mut now_ms = 1_000;
        let mut log = Vec::new();
        let mut saved_through = 0;
        // Begun, but not known to the store to be done.
        let mut under_way = None;
        let mut backups = Vec::new();
        for index in 1..=600 {
            let command = random.command(&mut now_ms);
            let expected = memory.apply_entry(index, &command);
            let outcome = disk.apply_entry(index, &command);
            if !matches!(expected, crate::ApplyOutcome::Applied(_)) {
                assert_eq!(outcome, expected, "seed {seed}, entry {index}");
            }
            log.push(command);
            assert_eq!(disk.has_expired(now_ms), memory.has_expired(now_ms));

            match random.below(40) {
                0 if under_way.is_none() => {
                    under_way = Some((index, disk.begin_checkpoint().unwrap()));
                }
                1 => {
                    if let Some((index, checkpoint)) = under_way.take() {
                        let saved = checkpoint.write(&metadata(index)).unwrap();
                        disk.checkpointed(&saved);
                        saved_through = index;
                    }
                }
                2 => {
                    // A crash, perhaps after a checkpoint that nobody was told about.
                    if let Some((index, checkpoint)) = under_way.take() {
                        if random.below(2) == 0 {
                            checkpoint.write(&metadata(index)).unwrap();
                            saved_through = index;
                        }
                    }
                    backups.clear();
                    drop(disk);
                    let recovered = Persistence::open_with(&dir.0, DISK).unwrap();
                    let found = recovered.snapshot.map_or(0, |m| m.last_included_index);
                    assert_eq!(found, saved_through, "seed {seed}");
                    disk = recovered.state;
                    for (i, command) in log.iter().enumerate().skip(found as usize) {
                        disk.apply_entry(i as u64 + 1, command);
                    }
                }
                3 => assert_eq!(encoded(&disk), encoded(&memory), "seed {seed}, {index}"),
                4 => {
                    // A backup: the state now, whatever is applied before it is written.
                    backups.push((disk.freeze(), encoded(&memory)));
                }
                5 => {
                    for (frozen, then) in backups.drain(..) {
                        let path = dir.0.join("backup");
                        let file = PreparedSnapshot::write(&path, &metadata(1), &frozen).unwrap();
                        assert_eq!(std::fs::read(file.path()).unwrap(), then);
                    }
                }
                _ => {}
            }
            let key = random.key();
            assert_eq!(disk.get(&key), memory.get(&key), "seed {seed}, {index}");
            let prefix = ["", "a/", "b/1", "c"][random.below(4) as usize];
            let after = (random.below(2) == 0).then(|| random.key());
            let listing = listing(prefix, after, 1 + random.below(12) as usize);
            assert_eq!(disk.list(&listing), memory.list(&listing), "seed {seed}");
        }
        checkpoint(&mut disk, 600);
        assert_eq!(encoded(&disk), encoded(&memory));
        assert_eq!(disk.len(), memory.len());
        assert_eq!(disk.expiring_count(), memory.expiring_count());
        assert_eq!(disk.unsaved_bytes(), 0);
        let size = encoded(&memory).len() as u64;
        let counted = disk.checkpoint_bytes().unwrap();
        assert!(counted <= size && counted + 4096 > size, "{counted} {size}");
    }
}

#[test]
fn a_key_that_expires_sooner_than_one_already_looked_at_is_found() {
    let dir = TestDir::new();
    let mut store = new_store(&dir);
    let expiring = |key: &str, expires_at_ms| Command::ExpiringTransaction {
        transaction: Transaction {
            checks: vec![],
            writes: vec![Write {
                key: key.into(),
                value: Some(vec![]),
            }],
        },
        expires_at_ms: [(0, expires_at_ms)].into(),
    };
    store.apply(&expiring("a", 500));
    store.apply(&expiring("b", 900));
    checkpoint(&mut store, 1);
    assert!(store.has_expired(1000));
    // From a leader whose clock is behind.
    store.apply(&expiring("c", 200));
    checkpoint(&mut store, 2);
    store.apply(&Command::ExpireKeys { now_ms: 1000 });
    assert!(!store.has_expired(1000));
    checkpoint(&mut store, 3);
    assert_eq!(store.len(), 0);
}

#[test]
fn a_read_answers_as_of_when_it_began() {
    let dir = TestDir::new();
    let mut store = new_store(&dir);
    store.apply(&put("a", "1"));
    store.apply(&put("b", "1"));
    checkpoint(&mut store, 2);
    let (get, list) = (
        store.begin_get("a"),
        store.begin_list(&listing("", None, 10)),
    );
    assert!(matches!(get, Reading::OnDisk(_)));
    store.apply(&put("a", "2"));
    store.apply(&put("c", "2"));
    assert!(matches!(store.begin_get("a"), Reading::Done(_)));
    checkpoint(&mut store, 4);
    assert_eq!(get.finish().unwrap(), Some(b"1".to_vec()));
    let page = list.finish().unwrap();
    let keys: Vec<_> = page.entries.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys, ["a", "b"]);
    assert_eq!(page.entries[0].value, Some(b"1".to_vec()));
    assert_eq!(store.get("a"), Some(b"2".to_vec()));
}

/// Three keys through entry 3 in a snapshot, two more entries in the log.
fn node_in_memory(dir: &TestDir) {
    let mut persistence = Persistence::open(&dir.0).unwrap().persistence;
    let mut state = KvStore::new();
    for index in 1..=5 {
        let command = put(&format!("k{index}"), "v");
        let entry = LogEntry {
            term: 3,
            index,
            command: command.encode().unwrap(),
        };
        persistence.append(&entry).unwrap();
        if index <= 3 {
            state.apply_entry(index, &command);
        }
    }
    let saved = persistence.save_snapshot_and_compact(metadata(3), &state);
    saved.unwrap();
}

#[test]
fn a_node_may_change_where_its_data_is_at_every_start() {
    let dir = TestDir::new();
    node_in_memory(&dir);
    let mut before = None;
    for mode in [DataMode::Memory, DISK, DISK, DataMode::Memory, DISK] {
        let recovered = Persistence::open_with(&dir.0, mode).unwrap();
        assert_eq!(recovered.state.is_on_disk(), mode == DISK);
        assert_eq!(recovered.snapshot, Some(metadata(3)));
        assert_eq!(recovered.persistence.snapshot_base(), 3);
        let after: Vec<u64> = recovered.entries.iter().map(|e| e.index).collect();
        assert_eq!(after, [4, 5]);
        let state = encoded(&recovered.state);
        assert_eq!(*before.get_or_insert_with(|| state.clone()), state);
        assert_eq!(dir.data_files().len(), usize::from(mode == DISK));
    }
}

#[test]
fn a_node_without_a_checkpoint_can_go_back_to_memory() {
    let dir = TestDir::new();
    drop(new_store(&dir));
    let recovered = Persistence::open(&dir.0).unwrap();
    assert!(recovered.snapshot.is_none() && recovered.state.is_empty());
    assert!(!dir.snapshot().exists() && dir.data_files().is_empty());
}

#[test]
fn files_that_an_interrupted_move_left_behind_are_deleted() {
    let dir = TestDir::new();
    node_in_memory(&dir);
    // It died after filling the new file, before that became the current one.
    let (_, store) = import_snapshot_file(&dir.snapshot(), &dir.0, DiskOptions::default()).unwrap();
    store.keep_file();
    drop(store);
    assert_eq!(dir.data_files().len(), 1);
    assert!(!Persistence::open(&dir.0).unwrap().state.is_on_disk());
    assert!(dir.data_files().is_empty());
    // And here after that, before it deleted the old one.
    drop(new_store(&dir));
    let current = dir.data_files();
    std::fs::copy(&current[0], dir.0.join("data-1-99.redb")).unwrap();
    assert_eq!(new_store(&dir).get("k1"), Some(b"v".to_vec()));
    assert_eq!(dir.data_files(), current);
}

#[test]
fn the_file_of_a_state_that_is_not_adopted_goes_with_it() {
    let dir = TestDir::new();
    node_in_memory(&dir);
    let import = || import_snapshot_file(&dir.snapshot(), &dir.0, DiskOptions::default());
    let (_, store) = import().unwrap();
    let reading = store.begin_get("k1");
    assert_eq!(dir.data_files().len(), 1);
    drop(store);
    // Not before the last read is done.
    assert_eq!(reading.finish().unwrap(), Some(b"v".to_vec()));
    assert!(dir.data_files().is_empty());

    let (_, store) = import().unwrap();
    store.keep_file();
    store.retire_file();
    drop(store);
    assert!(dir.data_files().is_empty());
}

#[test]
fn the_snapshot_of_a_checkpoint_is_the_one_a_node_in_memory_writes() {
    let dir = TestDir::new();
    let (mut memory, mut disk) = (KvStore::new(), new_store(&dir));
    assert!(disk
        .last_checkpoint()
        .unwrap()
        .write_snapshot(&dir.snapshot())
        .is_err());
    for index in 1..=50 {
        let command = put(&format!("k{}", index % 30), &index.to_string());
        memory.apply_entry(index, &command);
        disk.apply_entry(index, &command);
    }
    checkpoint(&mut disk, 50);
    disk.apply(&put("later", "x"));
    let last = disk.last_checkpoint().unwrap();
    let file = last.write_snapshot(&dir.snapshot()).unwrap();
    let bytes = std::fs::read(file.path()).unwrap();
    assert_eq!(bytes, encode_snapshot(&metadata(50), &memory).unwrap());
}

#[test]
fn an_import_of_many_megabytes_is_complete() {
    let dir = TestDir::new();
    let mut state = KvStore::new();
    let value = "x".repeat(1 << 20);
    for i in 0..70 {
        state.apply(&put(&format!("k{i}"), &value));
    }
    let path = dir.0.join("sent");
    std::fs::write(&path, encode_snapshot(&metadata(7), &state).unwrap()).unwrap();
    let (found, store) = import_snapshot_file(&path, &dir.0, DiskOptions::default()).unwrap();
    assert_eq!((found, store.len()), (metadata(7), 70));
    assert_eq!(encoded(&store), encoded(&state));
}

#[test]
fn a_restored_backup_can_be_opened_on_the_disk() {
    let dir = TestDir::new();
    let mut store = new_store(&dir);
    store.apply(&put("k", "v"));
    checkpoint(&mut store, 1);
    let last = store.last_checkpoint().unwrap();
    let backup = last.write_snapshot(&dir.0.join("backup")).unwrap();
    let node = dir.0.join("node");
    restore_backup(backup.path(), &node, Membership::of_ids([5])).unwrap();
    let recovered = Persistence::open_with(&node, DISK).unwrap();
    assert_eq!(recovered.state.get("k"), Some(b"v".to_vec()));
    assert_eq!(recovered.snapshot.unwrap().membership.len(), 1);
}

// ---- damage ------------------------------------------------------------------------------

/// Where the 200 bytes of the value are in the file.
fn position_of_value(file: &Path) -> usize {
    let bytes = std::fs::read(file).unwrap();
    let mut found = bytes.windows(200).rposition(|w| w == [b'V'; 200]);
    found.take().expect("the value is in the file")
}

fn node_with_a_value(dir: &TestDir) -> PathBuf {
    let mut store = new_store(dir);
    store.apply(&put("k", &"V".repeat(200)));
    checkpoint(&mut store, 1);
    drop(store);
    dir.data_files().remove(0)
}

#[test]
fn a_damaged_value_is_reported_when_it_is_read() {
    let dir = TestDir::new();
    let file = node_with_a_value(&dir);
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[position_of_value(&file) + 77] ^= 4;
    std::fs::write(&file, bytes).unwrap();
    let store = new_store(&dir);
    let error = store.begin_get("k").finish().unwrap_err().to_string();
    assert!(error.contains("damaged"), "{error}");

    // The whole file is compared with its checksums if that is asked for.
    let check = DataMode::Disk(DiskOptions {
        check_on_open: true,
        ..DiskOptions::default()
    });
    drop(store);
    assert!(Persistence::open_with(&dir.0, check).is_err());
}

#[test]
fn a_file_that_is_missing_or_empty_is_not_taken_for_an_empty_state() {
    for damage in [
        |file: &Path| std::fs::remove_file(file).unwrap(),
        |file: &Path| std::fs::write(file, b"").unwrap(),
        |file: &Path| std::fs::write(file, [0; 5000]).unwrap(),
    ] {
        let dir = TestDir::new();
        let file = node_with_a_value(&dir);
        damage(&file);
        let empty = std::fs::metadata(&file).is_ok_and(|m| m.len() == 0);
        for mode in [DISK, DataMode::Memory] {
            let error = Persistence::open_with(&dir.0, mode).err().unwrap();
            let error = error.to_string();
            assert_eq!(error.contains("it is empty"), empty, "{error}");
        }
    }
}

#[test]
fn damage_to_the_name_of_the_file_is_reported_and_older_builds_refuse_it() {
    let dir = TestDir::new();
    let file = node_with_a_value(&dir);
    let sound = std::fs::read(dir.snapshot()).unwrap();
    // What a build does that knows only snapshots: refuse, not start empty.
    assert!(decode_snapshot(&sound).is_err());
    assert!(decode_snapshot_file(&dir.snapshot()).is_err());
    for bit in 0..sound.len() * 8 {
        let mut damaged = sound.clone();
        damaged[bit / 8] ^= 1 << (bit % 8);
        std::fs::write(dir.snapshot(), damaged).unwrap();
        assert!(Persistence::open(&dir.0).is_err(), "bit {bit}");
        // A damaged name must not have the data deleted as somebody else's.
        assert!(file.exists(), "bit {bit}");
    }
    std::fs::write(dir.snapshot(), sound).unwrap();
    assert!(new_store(&dir).get("k").is_some());
}

/// The format of a data file, as builds up to Phase 60 look at it: they read 1 and refuse others.
fn format_of(dir: &TestDir) -> u32 {
    use redb::{ReadableDatabase, ReadableTable, TableDefinition};
    let mut files = std::fs::read_dir(&dir.0).unwrap().flatten();
    let file = files.find(|f| f.path().extension().is_some_and(|e| e == "redb"));
    let db = redb::Database::open(file.unwrap().path()).unwrap();
    let meta: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
    let meta = db.begin_read().unwrap().open_table(meta).unwrap();
    let format = meta.get("format").unwrap().unwrap();
    u32::from_le_bytes(format.value().try_into().unwrap())
}

/// Applies the entry at `index` and brings the data file up to it.
fn apply_and_save(state: &mut KvStore, index: u64, command: &Command) {
    state.apply_entry(index, command);
    let metadata = SnapshotMetadata {
        last_included_index: index,
        last_included_term: 1,
        membership: Membership::new([(1, "a:1".to_string())]),
    };
    let saved = state.begin_checkpoint().unwrap().write(&metadata).unwrap();
    drop(state.checkpointed(&saved));
}

#[test]
fn the_cluster_version_is_kept_and_only_then_is_the_format_a_new_one() {
    let dir = TestDir::new();
    let mut state = Persistence::open_with(&dir.0, DISK).unwrap().state;
    let put = Command::Put {
        key: "k".into(),
        value: b"v".to_vec(),
    };
    apply_and_save(&mut state, 1, &put);
    drop(state);
    assert_eq!(format_of(&dir), 1, "a node can still go back");

    let mut state = Persistence::open_with(&dir.0, DISK).unwrap().state;
    assert_eq!(state.cluster_version(), 0);
    apply_and_save(&mut state, 2, &Command::RaiseVersion { version: 1 });
    // Sent to another node, it is in the snapshot.
    let other = TestDir::new();
    let sent = state
        .last_checkpoint()
        .unwrap()
        .write_snapshot(&other.snapshot());
    let sent = sent.unwrap();
    let (_, received) = decode_snapshot_file(sent.path()).unwrap();
    assert_eq!(received.cluster_version(), 1);
    let imported = import_snapshot_file(sent.path(), &other.0, DiskOptions::default());
    assert_eq!(imported.unwrap().1.cluster_version(), 1);
    drop(state);
    assert_eq!(format_of(&dir), 2);

    // It moves to memory and back with the data.
    for mode in [DISK, DataMode::Memory, DISK] {
        let state = Persistence::open_with(&dir.0, mode).unwrap().state;
        assert_eq!(state.cluster_version(), 1);
        assert_eq!(state.get("k"), Some(b"v".to_vec()));
    }

    // A later release raised it further: this build must not touch the file.
    let mut state = Persistence::open_with(&dir.0, DISK).unwrap().state;
    let version = crate::CLUSTER_VERSION + 1;
    apply_and_save(&mut state, 3, &Command::RaiseVersion { version });
    drop(state);
    for mode in [DISK, DataMode::Memory] {
        let error = Persistence::open_with(&dir.0, mode).err().unwrap();
        assert!(
            error.to_string().contains("with a newer release"),
            "{error}"
        );
    }
}
