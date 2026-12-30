//! What is written to disk and into the log, byte for byte, as Phase 60 wrote it (with the
//! `bincode` library). Existing clusters hold data in these formats: a line in `formats.txt` that
//! no longer matches means that a node could not read what it wrote before an upgrade. Lines are
//! only ever added.

use crate::kv_store::{Command, KvStore};
use crate::snapshot::{decode_snapshot, encode_snapshot, SnapshotMetadata};
use crate::transaction::{Check, Expected, Transaction, Write};
use crate::{hard_state, wal::Wal};
use raft_core::{LogEntry, Membership, PersistentState};
use std::collections::BTreeMap;

/// The bytes on record under `name`.
pub(crate) fn recorded(name: &str) -> Vec<u8> {
    let line = include_str!("formats.txt")
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no line {name} in formats.txt"));
    let digits = line.trim().as_bytes().chunks(2);
    digits
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

pub(crate) fn assert_as_recorded(name: &str, bytes: &[u8]) {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    assert!(
        bytes == recorded(name),
        "{name} is encoded differently now: {hex}"
    );
}

fn transaction() -> Transaction {
    let check = |key: &str, expected| Check {
        key: key.into(),
        expected,
    };
    Transaction {
        checks: vec![
            check("a", Expected::Absent),
            check("b", Expected::Present),
            check("c", Expected::Value(b"3".to_vec())),
        ],
        writes: vec![
            Write {
                key: "a".into(),
                value: Some(b"1".to_vec()),
            },
            Write {
                key: "b".into(),
                value: None,
            },
        ],
    }
}

/// One of every kind that Phase 60 had, in the order of their numbers.
fn commands() -> Vec<Command> {
    let put = Command::Put {
        key: "k\u{e9}y".into(),
        value: vec![0, 255, 7],
    };
    vec![
        put.clone(),
        Command::Delete { key: "k".into() },
        Command::NoOp,
        Command::AddNode {
            id: 4,
            addr: "node4:7000".into(),
        },
        Command::RemoveNode { id: 4 },
        Command::RegisterSession,
        Command::Session {
            client_id: 9,
            seq: 3,
            first_unanswered: 2,
            command: Box::new(put),
        },
        Command::Timed {
            now_ms: 1_700_000_000_000,
            idle_timeout_ms: 60_000,
            command: Box::new(Command::RegisterSession),
        },
        Command::Transaction(transaction()),
        Command::ExpiringTransaction {
            transaction: transaction(),
            expires_at_ms: BTreeMap::from([(0, 1_700_000_005_000)]),
        },
        Command::ExpireKeys {
            now_ms: 1_700_000_000_000,
        },
    ]
}

/// New since then. Its line is what Phase 61 writes.
#[test]
fn newer_commands_are_encoded_as_before() {
    let encoded = Command::RaiseVersion { version: 1 }.encode().unwrap();
    assert_as_recorded("command-11", &encoded);
}

#[test]
fn commands_are_encoded_as_before() {
    for (number, command) in commands().iter().enumerate() {
        let encoded = command.encode().unwrap();
        assert_eq!(encoded[..4], (number as u32).to_le_bytes());
        assert_as_recorded(&format!("command-{number}"), &encoded);
        assert_eq!(&Command::decode(&encoded).unwrap(), command);
    }
}

#[test]
fn the_vote_file_is_as_before() {
    for (name, voted_for) in [("vote", Some(2)), ("no-vote", None)] {
        let state = PersistentState {
            current_term: 7,
            voted_for,
        };
        let encoded = hard_state::encode(&state).unwrap();
        assert_as_recorded(name, &encoded);
        let read = hard_state::decode(&encoded).unwrap();
        assert_eq!((read.current_term, read.voted_for), (7, voted_for));
    }
}

fn entries() -> Vec<LogEntry> {
    let entry = |(index, command): (u64, &Command)| LogEntry {
        term: 2,
        index,
        command: command.encode().unwrap(),
    };
    (1..).zip(&commands()).map(entry).collect()
}

#[test]
fn the_log_file_is_as_before() {
    let file = std::env::temp_dir().join(format!("quorum-format-{}.wal", std::process::id()));
    let _ = std::fs::remove_file(&file);
    let mut wal = Wal::open(&file).unwrap();
    wal.append_batch(&entries()).unwrap();
    drop(wal);
    let (bytes, read) = (std::fs::read(&file).unwrap(), Wal::replay(&file));
    std::fs::remove_file(&file).unwrap();
    assert_as_recorded("log", &bytes);
    assert_eq!(read.unwrap(), entries());
}

pub(crate) fn metadata() -> SnapshotMetadata {
    SnapshotMetadata {
        last_included_index: 11,
        last_included_term: 2,
        membership: Membership::new([(1, "a:1".to_string()), (2, "b:2".to_string())]),
    }
}

/// A state with something of everything in it: keys, one that expires, sessions with applied and
/// refused requests, a clock.
pub(crate) fn state() -> KvStore {
    let mut store = KvStore::new();
    let timed = |command| Command::Timed {
        now_ms: 1_700_000_000_000,
        idle_timeout_ms: 0,
        command: Box::new(command),
    };
    let in_session = |seq, command| Command::Session {
        client_id: 1,
        seq,
        first_unanswered: 1,
        command: Box::new(command),
    };
    store.apply_entry(1, &timed(Command::RegisterSession));
    let put = |key: &str| Command::Put {
        key: key.into(),
        value: b"v".to_vec(),
    };
    store.apply_entry(2, &timed(in_session(1, put("b"))));
    store.apply_entry(3, &in_session(2, Command::Transaction(transaction())));
    store.apply_entry(4, &put("c"));
    store.apply_entry(
        5,
        &Command::ExpiringTransaction {
            transaction: Transaction {
                checks: Vec::new(),
                writes: transaction().writes[..1].to_vec(),
            },
            expires_at_ms: BTreeMap::from([(0, 1_700_000_005_000)]),
        },
    );
    store
}

#[test]
fn a_snapshot_is_as_before() {
    let encoded = encode_snapshot(&metadata(), &state()).unwrap();
    assert_as_recorded("snapshot-5", &encoded);
    let (read, store) = decode_snapshot(&encoded).unwrap();
    assert_eq!(read, metadata());
    assert_eq!(encode_snapshot(&read, &store).unwrap(), encoded);
}

/// Once the cluster version is raised, snapshots hold it, in a format of its own that older builds
/// refuse. All else is the same.
#[test]
fn a_snapshot_with_a_cluster_version_is_as_before() {
    let mut store = state();
    let before = encode_snapshot(&metadata(), &store).unwrap();
    store.apply_entry(6, &Command::RaiseVersion { version: 1 });
    let encoded = encode_snapshot(&metadata(), &store).unwrap();
    assert_as_recorded("snapshot-6", &encoded);
    assert_eq!(encoded[4..8], 6u32.to_le_bytes());
    assert_eq!(encoded[20..encoded.len() - 4], before[20..]);
    assert_eq!(encoded[encoded.len() - 4..], 1u32.to_le_bytes());
    let (_, read) = decode_snapshot(&encoded).unwrap();
    assert_eq!(read.cluster_version(), 1);
}

/// What a later release may write must stop this build, not be misread by it.
#[test]
fn a_snapshot_of_a_newer_cluster_is_refused() {
    let mut store = state();
    let version = crate::CLUSTER_VERSION + 1;
    store.apply_entry(6, &Command::RaiseVersion { version });
    let refused = decode_snapshot(&encode_snapshot(&metadata(), &store).unwrap());
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("use a newer release"), "{error}");
}

#[test]
fn the_cluster_version_never_goes_down() {
    let mut store = KvStore::new();
    store.apply(&Command::RaiseVersion { version: 1 });
    store.apply(&Command::RaiseVersion { version: 0 });
    assert_eq!(store.cluster_version(), 1);
}
