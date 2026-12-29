//! What the readers do with damaged files: report the damage, never crash, and never pass off
//! something else as what was stored.

use crate::checksum::crc32;
use crate::hard_state;
use crate::kv_store::{Command, KvStore};
use crate::snapshot::{
    decode_snapshot, encode_snapshot, SnapshotMetadata, SNAPSHOT_FORMAT_VERSION,
};
use crate::snapshot_file::{decode_snapshot_file, SnapshotFile};
use crate::wal::Wal;
use raft_core::{LogEntry, Membership, PersistentState};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestFile(PathBuf);

impl TestFile {
    fn new() -> Self {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let name = format!("quorum-damage-{}-{n}", std::process::id());
        Self(std::env::temp_dir().join(name))
    }
}

impl Drop for TestFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn entries() -> Vec<LogEntry> {
    (1..=6)
        .map(|index| LogEntry {
            term: 2,
            index,
            command: Command::Put {
                key: format!("key-{index}"),
                value: vec![0xA0 + index as u8; 30],
            }
            .encode()
            .unwrap(),
        })
        .collect()
}

fn metadata() -> SnapshotMetadata {
    SnapshotMetadata {
        last_included_index: 6,
        last_included_term: 2,
        membership: Membership::new([(1, "a:1".to_string()), (2, "b:2".to_string())]),
    }
}

fn snapshot() -> Vec<u8> {
    let mut store = KvStore::new();
    for entry in entries() {
        store.apply_entry(entry.index, &Command::decode(&entry.command).unwrap());
    }
    // Two sessions: they are what the format versions store differently.
    store.apply_entry(7, &Command::RegisterSession);
    let timed = Command::Timed {
        now_ms: 1_700_000_000_000,
        idle_timeout_ms: 60_000,
        command: Box::new(Command::RegisterSession),
    };
    store.apply_entry(8, &timed);
    let expiring = Command::ExpiringTransaction {
        transaction: crate::Transaction {
            checks: Vec::new(),
            writes: vec![crate::Write {
                key: "lease".into(),
                value: Some(b"v".to_vec()),
            }],
        },
        expires_at_ms: [(0, 1_700_000_005_000)].into(),
    };
    store.apply_entry(9, &expiring);
    encode_snapshot(&metadata(), &store).unwrap()
}

/// Every copy of `sound` with one bit flipped.
fn flipped(sound: &[u8]) -> impl Iterator<Item = (usize, Vec<u8>)> + '_ {
    (0..sound.len() * 8).map(|bit| {
        let mut damaged = sound.to_vec();
        damaged[bit / 8] ^= 1 << (bit % 8);
        (bit, damaged)
    })
}

#[test]
fn a_flipped_bit_anywhere_in_the_log_is_reported_and_the_file_is_left_alone() {
    let file = TestFile::new();
    Wal::open(&file.0)
        .unwrap()
        .append_batch(&entries())
        .unwrap();
    let sound = std::fs::read(&file.0).unwrap();
    assert_eq!(Wal::recover(&file.0).unwrap().entries.len(), 6);
    for (bit, damaged) in flipped(&sound) {
        std::fs::write(&file.0, &damaged).unwrap();
        assert!(
            Wal::recover(&file.0).is_err(),
            "bit {bit} was not noticed at startup"
        );
        assert_eq!(std::fs::read(&file.0).unwrap(), damaged, "bit {bit}");
    }
}

#[test]
fn a_log_cut_short_anywhere_yields_its_first_entries_unchanged() {
    let file = TestFile::new();
    Wal::open(&file.0)
        .unwrap()
        .append_batch(&entries())
        .unwrap();
    let sound = std::fs::read(&file.0).unwrap();
    for len in 0..sound.len() {
        std::fs::write(&file.0, &sound[..len]).unwrap();
        let read = Wal::recover(&file.0).unwrap().entries;
        assert_eq!(read, entries()[..read.len()], "cut at {len}");
    }
}

#[test]
fn a_flipped_bit_anywhere_in_a_snapshot_is_reported() {
    let file = TestFile::new();
    let sound = snapshot();
    assert!(decode_snapshot(&sound).is_ok());
    for (bit, damaged) in flipped(&sound) {
        assert!(decode_snapshot(&damaged).is_err(), "bit {bit}");
        if bit % 7 == 0 {
            std::fs::write(&file.0, &damaged).unwrap();
            assert!(decode_snapshot_file(&file.0).is_err(), "bit {bit}");
            assert!(SnapshotFile::open_checked(&file.0).is_err(), "bit {bit}");
        }
    }
    for len in 0..sound.len() {
        assert!(decode_snapshot(&sound[..len]).is_err(), "cut at {len}");
    }
}

/// A checksum says that the bytes arrived as they were sent, not that the sender was sane.
#[test]
fn a_snapshot_with_absurd_lengths_and_a_matching_checksum_is_an_error_not_a_crash() {
    let file = TestFile::new();
    for length in [1u64 << 40, 1 << 62, u64::MAX] {
        for version in 1..=SNAPSHOT_FORMAT_VERSION {
            let one_key = [1u64.to_le_bytes(), length.to_le_bytes()].concat();
            let after_metadata = [bincode::serialize(&metadata()).unwrap(), one_key].concat();
            // Positions, then a membership of one with an address of that length.
            let in_metadata = [
                6u64.to_le_bytes().to_vec(),
                2u64.to_le_bytes().to_vec(),
                1u64.to_le_bytes().to_vec(),
                1u32.to_le_bytes().to_vec(),
                length.to_le_bytes().to_vec(),
            ]
            .concat();
            for payload in [after_metadata, in_metadata] {
                let bytes = [
                    b"QSNP".to_vec(),
                    version.to_le_bytes().to_vec(),
                    (payload.len() as u64).to_le_bytes().to_vec(),
                    crc32(&payload).to_le_bytes().to_vec(),
                    payload,
                ]
                .concat();
                assert!(decode_snapshot(&bytes).is_err());
                std::fs::write(&file.0, &bytes).unwrap();
                assert!(decode_snapshot_file(&file.0).is_err());
                let _ = SnapshotFile::open_checked(&file.0);
            }
        }
    }
}

#[test]
fn a_flipped_bit_anywhere_in_the_vote_file_is_reported() {
    for voted_for in [None, Some(3)] {
        let state = PersistentState {
            current_term: 41,
            voted_for,
        };
        let sound = hard_state::encode(&state).unwrap();
        assert_eq!(hard_state::decode(&sound).unwrap().voted_for, voted_for);
        for (bit, damaged) in flipped(&sound) {
            assert!(hard_state::decode(&damaged).is_err(), "bit {bit}");
        }
    }
}

#[test]
fn damaged_commands_never_crash_the_decoder() {
    for entry in entries() {
        for (_, damaged) in flipped(&entry.command) {
            let _ = Command::decode(&damaged);
        }
        for len in 0..entry.command.len() {
            assert!(Command::decode(&entry.command[..len]).is_err());
        }
    }
}
