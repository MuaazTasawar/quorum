//! Looking into a backup, and starting a new cluster from one.
//!
//! A backup is a snapshot file (see [`crate::snapshot`]), so whatever a node can read from its
//! own disk it can be restored from, files written by older versions included.
//!
//! Restoring writes a node's storage directory as if the node had already taken a snapshot of
//! that state. Two things are changed on the way:
//!
//! - The members are those of the new cluster. Those of the old one, which the backup names, may
//!   not exist any more.
//! - The position in the log is moved far ahead, by the same amount on every node: see
//!   [`INDEX_GAP`] and [`TERM_GAP`].

use crate::hard_state::sync_parent_dir;
use crate::kv_store::KvStore;
use crate::lock::{DirLock, LockError};
use crate::persistence::{HARD_STATE_FILE, WAL_FILE};
use crate::snapshot::{
    remove_leftovers, PreparedSnapshot, SnapshotError, SnapshotMetadata, SNAPSHOT_FILE,
};
use crate::snapshot_file::decode_snapshot_file;
use raft_core::Membership;
use std::path::{Path, PathBuf};

/// How far ahead of the backup the restored log starts.
///
/// A client session's id is the index of the log entry that opened it. The old cluster went on
/// after the backup and may have opened sessions the backup does not know. If the new cluster
/// used the same indexes again, it would give such an id to somebody else, and a client that
/// still holds the old one would have its writes taken for repeats of the other's and dropped,
/// while being told that they are in effect. More than any cluster writes between two backups,
/// and small enough to restore thousands of times over.
pub const INDEX_GAP: u64 = 1 << 40;

/// How far ahead of the backup's term the restored state is.
///
/// Protects against a node of the old cluster that is started with its old data beside the
/// restored ones. Its log goes further than the backup, so without this it could be elected, and
/// its log would replace what was restored. With it, its log is the older one: it cannot be
/// elected, and is sent the restored state.
pub const TERM_GAP: u64 = 1 << 20;

/// What a backup holds.
#[derive(Debug)]
pub struct BackupContents {
    pub metadata: SnapshotMetadata,
    pub keys: usize,
    pub sessions: usize,
    pub file_bytes: u64,
}

impl BackupContents {
    fn of(path: &Path, metadata: SnapshotMetadata, state: &KvStore) -> std::io::Result<Self> {
        Ok(Self {
            metadata,
            keys: state.len(),
            sessions: state.session_count(),
            file_bytes: std::fs::metadata(path)?.len(),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error("the backup cannot be used: {0}")]
    Backup(SnapshotError),
    #[error(
        "{dir:?} already holds a node's data ({file}); restoring would destroy it. Restore into an \
         empty directory, or move that data away first"
    )]
    NotEmpty { dir: PathBuf, file: &'static str },
    #[error(transparent)]
    Lock(#[from] LockError),
    #[error("cannot use the storage directory: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot write the restored state: {0}")]
    Write(SnapshotError),
}

/// Checks a backup the way a restore does, decoding all of it, and says what is in it.
pub fn inspect_backup(path: &Path) -> Result<BackupContents, SnapshotError> {
    let (metadata, state) = decode_snapshot_file(path)?;
    Ok(BackupContents::of(path, metadata, &state)?)
}

/// Fills the storage directory `dir` of a new node from the backup at `path`. `members` are the
/// voters of the new cluster. Returns what the backup holds, as it is in the backup.
///
/// Refuses a directory that holds a node's data, or that a running node is using. All of it
/// takes effect with a single rename at the end: if it fails, or the machine dies, the directory
/// is as good as empty and the restore can be repeated.
pub fn restore_backup(
    path: &Path,
    dir: &Path,
    members: Membership,
) -> Result<BackupContents, RestoreError> {
    // First, so that nothing is created for a backup that is no good.
    let (metadata, mut state) = decode_snapshot_file(path).map_err(RestoreError::Backup)?;
    let contents = BackupContents::of(path, metadata, &state)?;

    std::fs::create_dir_all(dir)?;
    let _lock = DirLock::acquire(dir)?;
    for file in [SNAPSHOT_FILE, WAL_FILE, HARD_STATE_FILE] {
        if dir.join(file).try_exists()? {
            return Err(RestoreError::NotEmpty {
                dir: dir.to_path_buf(),
                file,
            });
        }
    }
    remove_leftovers(dir);

    // No vote and no log are written: a node that finds only a snapshot starts in the
    // snapshot's term, not having voted in it, with nothing after it. All of that is true.
    let restored = SnapshotMetadata {
        last_included_index: contents
            .metadata
            .last_included_index
            .saturating_add(INDEX_GAP),
        last_included_term: contents
            .metadata
            .last_included_term
            .saturating_add(TERM_GAP),
        membership: members,
    };
    let target = dir.join(SNAPSHOT_FILE);
    PreparedSnapshot::write(&target, &restored, &state.freeze())
        .and_then(|prepared| prepared.adopt(&target))
        .map_err(RestoreError::Write)?;
    sync_parent_dir(&target)?;
    Ok(contents)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv_store::{ApplyOutcome, Command};
    use crate::persistence::Persistence;
    use crate::snapshot::save_snapshot;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("quorum-backup-{}-{n}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn backup(&self) -> PathBuf {
            self.0.join("some.backup")
        }
        fn node(&self) -> PathBuf {
            self.0.join("node")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn put(key: &str) -> Command {
        Command::Put {
            key: key.into(),
            value: key.as_bytes().to_vec(),
        }
    }

    /// Two keys and one session (id 3, which has done its write 1), at index 4 in term 7.
    fn write_backup(dir: &TestDir) -> KvStore {
        let mut state = KvStore::new();
        state.apply_entry(1, &put("a"));
        state.apply_entry(3, &Command::RegisterSession);
        state.apply_entry(4, &session_write(3, 1, "b"));
        let metadata = SnapshotMetadata {
            last_included_index: 4,
            last_included_term: 7,
            membership: Membership::of_ids([1, 2, 3]),
        };
        save_snapshot(dir.backup(), metadata, &state).unwrap();
        state
    }

    fn session_write(client_id: u64, seq: u64, key: &str) -> Command {
        Command::Session {
            client_id,
            seq,
            first_unanswered: 1,
            command: Box::new(put(key)),
        }
    }

    #[test]
    fn a_restored_directory_opens_as_a_node_with_the_same_data_and_the_new_members() {
        let dir = TestDir::new();
        write_backup(&dir);
        let members = Membership::new([(4, "four:7000".to_string()), (5, "five:7000".into())]);

        let contents = restore_backup(&dir.backup(), &dir.node(), members.clone()).unwrap();
        assert_eq!((contents.keys, contents.sessions), (2, 1));
        assert_eq!(contents.metadata.last_included_index, 4);

        let recovered = Persistence::open(dir.node()).unwrap();
        let snapshot = recovered.snapshot.expect("the restored state");
        assert_eq!(snapshot.metadata.membership, members);
        assert_eq!(snapshot.metadata.last_included_index, 4 + INDEX_GAP);
        assert_eq!(recovered.hard_state.current_term, 7 + TERM_GAP);
        assert_eq!(recovered.hard_state.voted_for, None);
        assert!(recovered.entries.is_empty());

        let mut state = snapshot.state;
        assert_eq!(state.get("a"), Some(&b"a".to_vec()));
        assert_eq!(state.get("b"), Some(&b"b".to_vec()));
        // The session came along: a write it had already done is still recognised.
        let again = state.apply_entry(5 + INDEX_GAP, &session_write(3, 1, "b"));
        assert_eq!(again, ApplyOutcome::Duplicate);
    }

    #[test]
    fn a_session_the_old_cluster_opened_after_the_backup_is_unknown_not_somebody_elses() {
        let dir = TestDir::new();
        let mut old = write_backup(&dir);
        // After the backup, the old cluster opens a session and does its first write.
        let ApplyOutcome::SessionRegistered(lost) = old.apply_entry(5, &Command::RegisterSession)
        else {
            panic!("no session");
        };
        old.apply_entry(6, &session_write(lost, 1, "x"));

        restore_backup(&dir.backup(), &dir.node(), Membership::of_ids([1])).unwrap();
        let restored = Persistence::open(dir.node()).unwrap().snapshot.unwrap();
        let mut state = restored.state;
        // The new cluster goes on, and many others open a session and write.
        let mut index = restored.metadata.last_included_index;
        for _ in 0..50 {
            index += 1;
            state.apply_entry(index, &Command::RegisterSession);
            index += 1;
            state.apply_entry(index, &session_write(index - 1, 1, "y"));
        }
        // Were its id taken again, its client would be told that this write is already in effect.
        let outcome = state.apply_entry(index + 1, &session_write(lost, 1, "x"));
        assert_eq!(outcome, ApplyOutcome::SessionUnknown);
        assert_eq!(state.get("x"), None);
    }

    #[test]
    fn inspecting_a_backup_changes_nothing() {
        let dir = TestDir::new();
        write_backup(&dir);
        let before = std::fs::read(dir.backup()).unwrap();
        let contents = inspect_backup(&dir.backup()).unwrap();
        assert_eq!((contents.keys, contents.sessions), (2, 1));
        assert_eq!(contents.file_bytes, before.len() as u64);
        assert_eq!(std::fs::read(dir.backup()).unwrap(), before);
        assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 1);
    }

    #[test]
    fn any_file_of_a_node_in_the_directory_stops_the_restore_and_stays_as_it_is() {
        for file in [SNAPSHOT_FILE, WAL_FILE, HARD_STATE_FILE] {
            let dir = TestDir::new();
            write_backup(&dir);
            std::fs::create_dir_all(dir.node()).unwrap();
            std::fs::write(dir.node().join(file), b"precious").unwrap();
            let error = restore_backup(&dir.backup(), &dir.node(), Membership::of_ids([1]));
            assert!(
                matches!(error, Err(RestoreError::NotEmpty { file: f, .. }) if f == file),
                "{file}: {error:?}"
            );
            assert_eq!(std::fs::read(dir.node().join(file)).unwrap(), b"precious");
        }
    }

    #[test]
    fn a_directory_in_use_is_refused() {
        let dir = TestDir::new();
        write_backup(&dir);
        std::fs::create_dir_all(dir.node()).unwrap();
        let _held = DirLock::acquire(&dir.node()).unwrap();
        let error = restore_backup(&dir.backup(), &dir.node(), Membership::of_ids([1]));
        assert!(matches!(error, Err(RestoreError::Lock(_))), "{error:?}");
    }

    #[test]
    fn a_damaged_or_cut_off_backup_is_refused_before_anything_is_created() {
        let dir = TestDir::new();
        write_backup(&dir);
        let good = std::fs::read(dir.backup()).unwrap();
        let mut bad: Vec<Vec<u8>> = (0..good.len()).map(|n| good[..n].to_vec()).collect();
        for at in 0..good.len() {
            let mut copy = good.clone();
            copy[at] ^= 1;
            bad.push(copy);
        }
        bad.push([&good[..], b"x"].concat());
        for bytes in bad {
            std::fs::write(dir.backup(), &bytes).unwrap();
            assert!(inspect_backup(&dir.backup()).is_err());
            let error = restore_backup(&dir.backup(), &dir.node(), Membership::of_ids([1]));
            assert!(matches!(error, Err(RestoreError::Backup(_))), "{error:?}");
            assert!(!dir.node().exists());
        }
    }

    #[test]
    fn a_restore_that_died_half_way_can_be_repeated() {
        let dir = TestDir::new();
        write_backup(&dir);
        std::fs::create_dir_all(dir.node()).unwrap();
        let half = dir.node().join("snapshot.1-0.snap.tmp");
        std::fs::write(&half, b"half").unwrap();
        restore_backup(&dir.backup(), &dir.node(), Membership::of_ids([1])).unwrap();
        assert!(!half.exists());
        assert!(Persistence::open(dir.node()).unwrap().snapshot.is_some());
    }

    #[test]
    fn a_backup_left_by_a_node_that_died_is_deleted_when_it_starts() {
        let dir = TestDir::new();
        std::fs::create_dir_all(dir.node()).unwrap();
        let left = dir.node().join("backup.77-3.snap.tmp");
        std::fs::write(&left, b"left").unwrap();
        Persistence::open(dir.node()).unwrap();
        assert!(!left.exists());
    }
}
