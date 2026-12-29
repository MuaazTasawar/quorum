//! Backups: a snapshot of everything written so far, taken on request and handed to whoever
//! asked for it, while the node carries on.
//!
//! A backup holds every write that was acknowledged before it was asked for. That is the same
//! promise a linearizable read makes, and it is kept the same way: only the leader takes one,
//! after a majority has confirmed, in a round begun after the request arrived, that it still is
//! the leader, and after it has applied everything committed by then.
//!
//! The file is written like the node's own snapshots (frozen state, another thread) but beside
//! them, under a temporary name. It is deleted once it has been sent, or by the next start if
//! the node dies first.

use super::jobs::{guarded, JobResult};
use super::*;
use storage::{PreparedSnapshot, SnapshotFile, SnapshotMetadata};

/// What a backup's file is called while it exists on the node.
const BACKUP_FILE: &str = "backup.snap";

/// A request for a backup.
pub struct ClientBackup {
    pub respond_to: oneshot::Sender<BackupReply>,
}

pub enum BackupReply {
    /// The state has been captured and is being written. The file, or why there is none, comes
    /// through here; how long that takes depends on how much there is.
    Writing(oneshot::Receiver<Result<BackupFile, String>>),
    NotLeader {
        leader_hint: Option<NodeId>,
    },
    /// Another backup is being taken from this node, or its file is still being sent. Each needs
    /// as much disk space as the state, so there is only ever one.
    Busy,
}

/// A finished backup, checked and open for reading. The file is deleted when this is dropped.
pub struct BackupFile {
    pub metadata: SnapshotMetadata,
    // The order matters: the file is closed before it is deleted.
    pub file: SnapshotFile,
    _on_disk: PreparedSnapshot,
    /// While this exists, no other backup is taken.
    _slot: Arc<()>,
}

#[cfg(test)]
impl BackupFile {
    /// A backup of `state` in `dir`, without a cluster.
    pub(crate) fn for_tests(dir: &std::path::Path, mut state: KvStore) -> Self {
        let metadata = SnapshotMetadata {
            last_included_index: 1,
            last_included_term: 1,
            membership: Membership::of_ids([1]),
        };
        let path = dir.join(BACKUP_FILE);
        let on_disk = PreparedSnapshot::write(&path, &metadata, &state.freeze()).unwrap();
        let (metadata, file) = SnapshotFile::open_checked(on_disk.path()).unwrap();
        Self {
            metadata,
            file,
            _on_disk: on_disk,
            _slot: Arc::default(),
        }
    }
}

/// The backup this node is taking, if any.
#[derive(Default)]
pub(super) struct Backups {
    waiting: Option<WaitingBackup>,
    writing: Option<oneshot::Sender<Result<BackupFile, String>>>,
    /// Shared with the backup's file for as long as that exists.
    slot: Arc<()>,
}

/// A backup that cannot start yet. See `PendingRead` for the two numbers.
struct WaitingBackup {
    respond_to: oneshot::Sender<BackupReply>,
    read_index: u64,
    required_seq: u64,
}

impl Backups {
    /// Whether the state is frozen for a backup.
    pub(super) fn is_writing(&self) -> bool {
        self.writing.is_some()
    }

    /// The heartbeat round a waiting backup needs a majority to answer.
    pub(super) fn required_seq(&self) -> Option<u64> {
        self.waiting.as_ref().map(|w| w.required_seq)
    }

    fn is_busy(&self) -> bool {
        // One whose client has gone is dropped by the next pass anyway.
        let waiting = self
            .waiting
            .as_ref()
            .is_some_and(|w| !w.respond_to.is_closed());
        waiting || self.is_writing() || Arc::strong_count(&self.slot) > 1
    }
}

impl Cluster {
    pub(super) fn handle_client_backup(&mut self, request: ClientBackup) {
        if self.volatile.role != Role::Leader || self.handover.is_some() {
            let leader_hint = match &self.handover {
                Some(handover) => Some(handover.target),
                None => self.known_leader,
            };
            let _ = request
                .respond_to
                .send(BackupReply::NotLeader { leader_hint });
            return;
        }
        if self.backups.is_busy() {
            let _ = request.respond_to.send(BackupReply::Busy);
            return;
        }
        // The same two conditions as for a linearizable read, for the same reasons: see
        // `handle_client_queries`.
        self.backups.waiting = Some(WaitingBackup {
            respond_to: request.respond_to,
            read_index: self.read_index(),
            required_seq: self.heartbeat_seq + 1,
        });
        self.start_read_round();
    }

    /// Starts the backup that is waiting, once it can be. Called at the end of every event-loop
    /// pass, after committed entries are applied.
    pub(super) fn drive_backup(&mut self) {
        let Some(waiting) = &self.backups.waiting else {
            return;
        };
        if waiting.respond_to.is_closed() {
            self.backups.waiting = None;
            return;
        }
        if self.volatile.role != Role::Leader {
            let leader_hint = self.known_leader;
            if let Some(waiting) = self.backups.waiting.take() {
                let _ = waiting
                    .respond_to
                    .send(BackupReply::NotLeader { leader_hint });
            }
            return;
        }
        let ready = self.volatile.last_applied >= waiting.read_index
            && self.leader_state.has_quorum_acked(
                waiting.required_seq,
                self.config.id,
                &self.membership,
            );
        // In memory, the state can be frozen for one purpose at a time.
        let on_disk = self.kv_store.is_on_disk();
        if !ready || (self.taking_snapshot && !on_disk) {
            return;
        }
        let index = self.volatile.last_applied;
        let Some(term) = self.log.term_at(index) else {
            return;
        };
        let metadata = SnapshotMetadata {
            last_included_index: index,
            last_included_term: term,
            membership: self.history.membership_at(index),
        };
        let Some(waiting) = self.backups.waiting.take() else {
            return;
        };
        let (written, receiver) = oneshot::channel();
        self.backups.writing = Some(written);
        let _ = waiting.respond_to.send(BackupReply::Writing(receiver));

        let slot = self.backups.slot.clone();
        let path = self.storage_dir().join(BACKUP_FILE);
        let state = self.kv_store.freeze();
        let job: jobs::Job = Box::new(move || {
            JobResult::BackupWritten(guarded(move || {
                let on_disk = PreparedSnapshot::write(&path, &metadata, &state)?;
                drop(state);
                // Reads it all back: a backup that is already damaged is not handed out.
                let (metadata, file) = SnapshotFile::open_checked(on_disk.path())?;
                Ok::<_, storage::SnapshotError>(BackupFile {
                    metadata,
                    file,
                    _on_disk: on_disk,
                    _slot: slot,
                })
            }))
        });
        if on_disk {
            self.jobs.submit_beside(job);
        } else {
            self.jobs.submit(job);
        }
    }

    pub(super) fn backup_written(&mut self, result: Result<BackupFile, String>) {
        self.kv_store.thaw();
        match &result {
            Ok(backup) => info!(
                index = backup.metadata.last_included_index,
                bytes = raft_core::SnapshotSource::total_len(&backup.file),
                "backup taken"
            ),
            Err(error) => error!(%error, "could not write a backup"),
        }
        if let Some(respond_to) = self.backups.writing.take() {
            // If the client has gone, this deletes the file.
            let _ = respond_to.send(result);
        }
    }
}
