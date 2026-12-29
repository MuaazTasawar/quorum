//! Snapshots and log compaction, and the InstallSnapshot transfer in both directions.
//!
//! Everything here that takes time in proportion to the size of the state is a job (see `jobs`):
//! this module starts it and, when it is done, puts the result into effect.

use super::jobs::{guarded, JobResult, ReceivedSnapshot};
use super::*;
use storage::{DataMode, PartialSnapshot, PreparedSnapshot};

/// The most chunks of a snapshot that may be on their way to a follower at once...
const MAX_WINDOW_CHUNKS: usize = 16;
/// ... and the most bytes, if the chunks are large (one chunk is always allowed).
const MAX_WINDOW_BYTES: usize = 4 * 1024 * 1024;

/// A peer that has not answered for this many (maximum) election timeouts counts as silent.
const SILENT_AFTER_TIMEOUTS: u32 = 5;

/// The most log appended while a shorter log file was being written that is added to it by the
/// event loop, which does nothing else meanwhile. More than that is added by another job...
const MAX_CATCH_UP_BYTES: u64 = 1024 * 1024;
/// ... but not more often than this, should the log grow as fast as it can be written.
const MAX_CATCH_UP_JOBS: u32 = 8;

/// How long after a failure to write a shorter log file to try again.
const TRIM_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(10);

/// A snapshot being received from the leader: where the transfer is, and the file it is stored
/// in as it arrives.
pub(super) struct Incoming {
    assembler: SnapshotAssembler,
    file: PartialSnapshot,
}

/// Part of the log that was moved out of memory.
#[derive(Debug)]
struct KeptLog(storage::StoredLog);

impl raft_core::StoredEntries for KeptLog {
    fn read(&self, first: u64, count: usize) -> Vec<LogEntry> {
        persist_must(self.0.read(first, count), "reading the log")
    }
}

/// Puts what was written to a file on the disk, away from the event loop when there is a
/// runtime to do it on.
fn sync_in_background(handle: std::io::Result<std::fs::File>) {
    let Ok(file) = handle else { return };
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            runtime.spawn_blocking(move || {
                let _ = file.sync_data();
            });
        }
        Err(_) => {
            let _ = file.sync_data();
        }
    }
}

/// A complete snapshot from the leader that is being checked, decoded and written to disk.
pub(super) struct Installing {
    index: u64,
    term: Term,
    total_len: u64,
    /// Who to tell when it is installed, and the last heartbeat round heard from them.
    from: NodeId,
    seq: u64,
}

impl Cluster {
    /// Starts a snapshot once enough entries have been applied since the last one,
    /// and trims whatever part of the log is safe to discard.
    ///
    /// A snapshot is optional: it only saves disk and replay time. So a failure to
    /// write one is logged and retried later, never fatal, unlike a failed write of
    /// the log itself.
    ///
    /// With the data on the disk it is a checkpoint that is taken, which brings the data file up
    /// to date. That is not optional: until then everything is held in memory.
    pub(super) fn maybe_snapshot(&mut self) {
        let threshold = self.config.snapshot_threshold;
        let on_disk = self.kv_store.is_on_disk();
        if threshold == 0 && !on_disk {
            return;
        }
        let applied = self.volatile.last_applied;
        let last_snapshot = self.persistence.snapshot_base();
        let many = threshold > 0
            && applied >= last_snapshot + threshold
            && applied >= self.snapshot_retry_after;
        let much_or_old = on_disk
            && applied > last_snapshot
            && (self.kv_store.unsaved_bytes() >= self.disk_limits.checkpoint_bytes
                || raft_core::clock::now().duration_since(self.last_checkpoint)
                    >= self.disk_limits.checkpoint_every);
        if (many || much_or_old)
            && !self.taking_snapshot
            && (on_disk || !self.backups.is_writing())
            && self.installing.is_none()
        {
            self.start_snapshot(applied);
        }
        self.compact_log();
        self.store_kept_log();
    }

    /// Starts writing a snapshot of the state machine as of `index`, which must be what it has
    /// applied. The state is frozen, not copied, and the node carries on meanwhile.
    fn start_snapshot(&mut self, index: u64) {
        let Some(term) = self.log.term_at(index) else {
            return;
        };
        let metadata = storage::SnapshotMetadata {
            last_included_index: index,
            last_included_term: term,
            membership: self.history.membership_at(index),
        };
        self.taking_snapshot = true;
        if let Some(checkpoint) = self.kv_store.begin_checkpoint() {
            self.jobs.submit(Box::new(move || {
                let started = std::time::Instant::now();
                JobResult::Checkpointed {
                    index,
                    result: guarded(move || checkpoint.write(&metadata)),
                    took: started.elapsed(),
                }
            }));
            return;
        }
        let state = self.kv_store.freeze();
        let path = self.persistence.snapshot_path().to_path_buf();
        self.jobs.submit(Box::new(move || {
            let started = std::time::Instant::now();
            // `state` is dropped with the closure, before the loop is told: see `thaw`.
            let result = guarded(move || PreparedSnapshot::write(&path, &metadata, &state));
            JobResult::Written {
                index,
                result,
                took: started.elapsed(),
            }
        }));
    }

    /// Puts the result of a finished job into effect.
    pub(super) fn handle_job_result(&mut self, result: JobResult) {
        match result {
            JobResult::Written {
                index,
                result,
                took,
            } => self.snapshot_written(index, result, took),
            JobResult::Checkpointed {
                index,
                result,
                took,
            } => self.checkpointed(index, result, took),
            JobResult::ReadFailed(error) => {
                persist_must(Err::<(), _>(error), "reading the data on disk")
            }
            JobResult::Loaded(result) => self.snapshot_loaded(result),
            JobResult::Received(result) => self.snapshot_received(result),
            JobResult::LogRewritten {
                upto,
                extended,
                result,
            } => self.log_rewritten(upto, extended, result),
            JobResult::LogStored {
                first,
                last,
                result,
            } => self.log_stored(first, last, result),
            JobResult::BackupWritten(result) => self.backup_written(result),
            JobResult::Freed => {}
        }
        self.jobs.finished();
    }

    /// The data file is up to date with the log through `index`. If it could not be written, the
    /// node stops, as it does when the log cannot be: everything since the last checkpoint would
    /// have to be held in memory from now on. The file is as it was, so nothing is lost.
    fn checkpointed(
        &mut self,
        index: u64,
        result: Result<storage::Saved, String>,
        took: std::time::Duration,
    ) {
        self.taking_snapshot = false;
        let saved = persist_must(result, "checkpoint");
        if let Some(unneeded) = self.kv_store.checkpointed(&saved) {
            self.free(unneeded);
        }
        self.persistence.checkpointed(index);
        self.last_checkpoint = raft_core::clock::now();
        self.data_file_bytes = self.kv_store.data_file_bytes().unwrap_or(0);
        self.snapshot_write.observe(took);
        self.snapshots_taken += 1;
        info!(index, took_ms = took.as_millis() as u64, "checkpoint taken");
    }

    /// The disk cannot keep up with the writes. Until the next checkpoint is done nothing more is
    /// applied, and no entry is added to the log, which is held in memory too: a leader leaves new
    /// writes in the queue, whose limits turn clients away, and a follower takes a message from the
    /// leader as if it had no entries.
    ///
    /// While the log is being trimmed, what was saved last is still in memory with it, so less may
    /// be added to it.
    pub(super) fn disk_is_behind(&self) -> bool {
        let limit = if self.trimming_log {
            let limits = &self.disk_limits;
            limits.checkpoint_bytes.min(limits.max_unsaved_bytes)
        } else {
            self.disk_limits.max_unsaved_bytes
        };
        self.kv_store.is_on_disk() && self.kv_store.unsaved_bytes() >= limit
    }

    /// Whether clients' writes are taken from their queue. A follower only says who leads.
    pub(super) fn takes_writes(&self) -> bool {
        self.volatile.role != Role::Leader || !self.disk_is_behind()
    }

    /// Drops something that takes a while to free, away from the event loop.
    fn free(&mut self, unneeded: impl Send + 'static) {
        let on_disk = self.kv_store.is_on_disk();
        self.jobs.submit(Box::new(move || {
            drop(unneeded);
            if on_disk {
                storage::allocator::give_back();
            }
            JobResult::Freed
        }));
    }

    /// Where the log may start as far as this node itself is concerned: `snapshot_retain` entries
    /// behind the newest snapshot. With the data on the disk also no more than a certain size, as
    /// the log is held in memory.
    fn wanted_log_start(&self) -> u64 {
        let snapshot_index = self.persistence.snapshot_base();
        let wanted = snapshot_index.saturating_sub(self.config.snapshot_retain);
        if !self.kv_store.is_on_disk() {
            return wanted;
        }
        let limit = self.disk_limits.retain_log_bytes;
        wanted.max(self.log.start_of_last_bytes(snapshot_index, limit))
    }

    fn snapshot_written(
        &mut self,
        index: u64,
        result: Result<PreparedSnapshot, String>,
        took: std::time::Duration,
    ) {
        self.taking_snapshot = false;
        self.kv_store.thaw();
        if index <= self.persistence.snapshot_base() {
            return; // one from the leader overtook it; dropping it deletes the file
        }
        let adopted = result.and_then(|prepared| {
            self.persistence
                .adopt_snapshot(prepared, index)
                .map_err(|e| e.to_string())
        });
        match adopted {
            Ok(()) => {
                self.snapshot_write.observe(took);
                self.snapshots_taken += 1;
                info!(index, took_ms = took.as_millis() as u64, "snapshot taken");
            }
            Err(error) => {
                error!(%error, index, "could not write a snapshot - carrying on without one");
                self.snapshot_retry_after = index + self.config.snapshot_threshold;
            }
        }
    }

    /// Discards the part of the log that the newest snapshot covers and nobody
    /// needs, keeping `snapshot_retain` entries behind the snapshot.
    ///
    /// A leader additionally keeps everything its slowest peer, learners included,
    /// has not yet confirmed: that peer is caught up by sending it log entries, and
    /// entries thrown away cannot be sent. Except for peers that are to be sent the snapshot
    /// instead (see `give_up_on_silent_peers` and `find_outrun_peers`): one dead or slow node
    /// must not make the log grow for ever.
    ///
    /// Only starts it: a job writes the shorter file while the node carries on, and
    /// `log_rewritten` puts it in place.
    ///
    /// Trimming rewrites the log file, all of what is kept. So while a peer holds the log back,
    /// each of its answers making a few more entries unneeded, it waits until at least half as
    /// many entries can go as stay: otherwise a slow peer would have the file rewritten with
    /// every answer, and slow down every write.
    pub(super) fn compact_log(&mut self) {
        let snapshot_index = self.persistence.snapshot_base();
        if snapshot_index <= self.log.base_index() || self.trimming_log {
            return;
        }
        // Whoever is sent the snapshot needs the log from there on, also while it is still being
        // written. (In memory, the snapshot that is sent is always the newest.)
        if self.kv_store.is_on_disk() && self.loading_snapshot {
            return;
        }
        let wanted = self.wanted_log_start();
        let mut upto = wanted;
        if let (true, Some((index, ..))) = (self.kv_store.is_on_disk(), &self.snapshot_cache) {
            upto = upto.min(*index);
        }
        if self.volatile.role == Role::Leader {
            upto = upto.min(self.slowest_peer_match());
        }
        // What is kept is written to the new file. That is not worth it while part of it had to be
        // moved out of memory: the node it is kept for has a long way to go.
        if upto <= self.log.base_index() || upto < self.log.stored_through() {
            return;
        }
        let (dropped, stay) = (upto - self.log.base_index(), self.log.last_index() - upto);
        if upto < wanted && dropped < stay.div_ceil(2) {
            return;
        }
        if self
            .trim_retry_at
            .is_some_and(|at| raft_core::clock::now() < at)
        {
            return;
        }
        let rewrite = self
            .persistence
            .begin_log_rewrite(upto)
            .expect("only what the snapshot covers is trimmed");
        let kept = self.log.entries_after(upto);
        self.trimming_log = true;
        self.jobs.submit(Box::new(move || JobResult::LogRewritten {
            upto,
            extended: 0,
            result: guarded(move || rewrite.write(&kept)),
        }));
    }

    /// A shorter log file has been written: puts it in place, with what was appended meanwhile.
    fn log_rewritten(
        &mut self,
        upto: u64,
        extended: u32,
        result: Result<storage::RewrittenLog, String>,
    ) {
        self.trimming_log = false;
        let mut rewritten = match result {
            Ok(rewritten) => rewritten,
            Err(error) => return self.trim_failed(upto, &error),
        };
        if !self.persistence.is_current(&rewritten) {
            // Entries were replaced, or a snapshot from the leader took the place of the log.
            debug!(upto, "the log has changed: its shorter file is of no use");
            return;
        }
        let since = self.log.entries_after(rewritten.through());
        if extended < MAX_CATCH_UP_JOBS
            && self
                .log
                .holds_more_than(rewritten.through(), u64::MAX, MAX_CATCH_UP_BYTES)
        {
            self.trimming_log = true;
            self.jobs
                .submit_next(Box::new(move || JobResult::LogRewritten {
                    upto,
                    extended: extended + 1,
                    result: guarded(move || rewritten.extend(&since).map(|()| rewritten)),
                }));
            return;
        }
        match self.persistence.adopt_rewritten_log(rewritten, &since) {
            Ok(()) => {
                self.log
                    .compact_through(upto)
                    .expect("only entries that exist are compacted");
                self.history.compact_through(upto);
                self.trim_retry_at = None;
                debug!(upto, "log compacted");
            }
            Err(e) if e.leaves_log_in_doubt() => persist_must(Err(e), "log replacement"),
            Err(e) => self.trim_failed(upto, &e.to_string()),
        }
    }

    /// With the data on the disk: moves the oldest part of the log from memory to a file, if it
    /// has become long because another node needs it. With much data, sending that node a snapshot
    /// takes so long that what is written meanwhile may not fit in memory.
    ///
    /// Only what this node itself has no more use for: what is behind the newest checkpoint.
    fn store_kept_log(&mut self) {
        if !self.kv_store.is_on_disk()
            || self.storing_log
            || self.trimming_log
            || self.log.memory_bytes() <= self.disk_limits.log_memory_bytes
            || self
                .store_retry_at
                .is_some_and(|at| raft_core::clock::now() < at)
        {
            return;
        }
        let limit = self.disk_limits.stored_log_bytes;
        let entries = self.log.oldest_in_memory(self.wanted_log_start(), limit);
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            return;
        };
        let (first, last) = (first.index, last.index);
        let dir = self.storage_dir().to_path_buf();
        self.storing_log = true;
        self.jobs
            .submit_beside(Box::new(move || JobResult::LogStored {
                first,
                last,
                result: guarded(move || storage::StoredLog::write(&dir, &entries)),
            }));
    }

    fn log_stored(&mut self, first: u64, last: u64, result: Result<storage::StoredLog, String>) {
        self.storing_log = false;
        match result {
            Ok(stored) => {
                self.store_retry_at = None;
                // Unless the log was trimmed meanwhile; the file is then deleted.
                if let Some(entries) = self.log.store(first, last, Arc::new(KeptLog(stored))) {
                    debug!(first, last, "moved part of the log out of memory");
                    self.free(entries);
                }
            }
            Err(error) => {
                error!(%error, "could not move part of the log out of memory - it will be retried");
                self.store_retry_at = Some(raft_core::clock::now() + TRIM_RETRY_AFTER);
            }
        }
    }

    /// The log is as it was, only longer than need be. Not fatal, and not tried again at once: a
    /// full disk would have it fail with every event.
    fn trim_failed(&mut self, upto: u64, error: &str) {
        error!(%error, upto, "could not trim the log - it will be retried");
        self.trim_retry_at = Some(raft_core::clock::now() + TRIM_RETRY_AFTER);
    }

    /// Whether this peer has not answered this leader for a long time. A peer that still
    /// answers, however slowly it catches up, is never silent; nor is a learner that has yet
    /// to answer for the first time (the catch-up timeout is what ends its wait).
    pub(super) fn is_silent(&self, peer_id: NodeId) -> bool {
        let silent_after = self.election_timeout.max * SILENT_AFTER_TIMEOUTS;
        self.leader_state
            .last_ack
            .get(&peer_id)
            .is_some_and(|&at| raft_core::clock::now().saturating_duration_since(at) > silent_after)
    }

    /// Whether the log is trimmed without waiting for this peer. Over as soon as it answers.
    pub(super) fn has_given_up_on(&self, peer_id: NodeId) -> bool {
        self.log_given_up.contains(&peer_id) && self.is_silent(peer_id)
    }

    /// Once per heartbeat interval: stops keeping the log for peers that no longer answer AND
    /// hold back more than `max_lag_bytes` of it. They are sent a snapshot when they return.
    ///
    /// Both conditions matter. A short outage costs the peer nothing, it is sent the entries it
    /// missed. And a peer that answers is making progress; see `find_outrun_peers` for those.
    ///
    /// Also ends transfers to silent peers, so that the snapshot is not held in memory for a
    /// node that is not there. The transfer starts again when the peer does.
    pub(super) fn give_up_on_silent_peers(&mut self) {
        let silent: Vec<NodeId> = self
            .membership
            .ids()
            .chain(self.learners.keys().copied())
            .filter(|&id| id != self.config.id && self.is_silent(id))
            .collect();
        self.snapshot_sends.retain(|id, _| !silent.contains(id));
        self.log_given_up.retain(|id| silent.contains(id));

        let limit = self.config.limits.max_lag_bytes;
        if limit == 0 {
            return;
        }
        let wanted = self.wanted_log_start();
        for id in silent {
            let confirmed = self.leader_state.match_index.get(&id).copied().unwrap_or(0);
            if self.log_given_up.contains(&id)
                || !self.log.holds_more_than(confirmed, wanted, limit)
                || self.sendable_snapshot_bytes().is_none()
            {
                continue;
            }
            warn!(
                peer_id = id,
                confirmed,
                limit_bytes = limit,
                "peer has stopped answering and holds back too much of the log - trimming it \
                 anyway; the peer will be sent a snapshot when it comes back"
            );
            self.log_given_up.insert(id);
        }
    }

    /// Once per heartbeat interval: finds the peers that answer but have fallen so far behind
    /// that the log held only for them is over `max_lag_bytes` AND larger than the snapshot.
    /// The log is then trimmed past them, so that they are sent the snapshot.
    ///
    /// The second condition is what makes this safe to do to a peer that is making progress:
    /// the snapshot replaces more bytes of log than it has itself, so it is never the longer
    /// way. A transfer that has begun is always finished, and the log after that snapshot kept
    /// (see `slowest_peer_match`): replacing it with a newer one half way could go on for ever.
    pub(super) fn find_outrun_peers(&mut self) {
        let before = std::mem::take(&mut self.outrun);
        let limit = self.config.limits.max_lag_bytes;
        if limit == 0 {
            return;
        }
        let wanted = self.wanted_log_start();
        let peers: Vec<NodeId> = self
            .membership
            .ids()
            .chain(self.learners.keys().copied())
            .filter(|&id| id != self.config.id)
            .collect();
        for id in peers {
            // 0 can also mean that a new leader does not know yet what the peer has.
            let confirmed = self.leader_state.match_index.get(&id).copied().unwrap_or(0);
            if confirmed == 0
                || self.is_silent(id)
                || self.needs_snapshot(id)
                || !self.log.holds_more_than(confirmed, wanted, limit)
            {
                continue;
            }
            let Some(snapshot_bytes) = self.sendable_snapshot_bytes() else {
                return;
            };
            if !self.log.holds_more_than(confirmed, wanted, snapshot_bytes) {
                continue;
            }
            if !before.contains(&id) {
                warn!(
                    peer_id = id,
                    confirmed,
                    limit_bytes = limit,
                    snapshot_bytes,
                    "peer answers but is too far behind - sending it a snapshot, which is less \
                     than the log it is missing"
                );
                *self.outrun_total.entry(id).or_default() += 1;
            }
            self.outrun.insert(id);
        }
    }

    /// The size of the newest snapshot, if it is small enough to be transferred. If it is not,
    /// the log is the only way to bring a peer up to date and must be kept for it.
    fn sendable_snapshot_bytes(&self) -> Option<u64> {
        let bytes = match self.kv_store.checkpoint_bytes() {
            Some(bytes) => bytes,
            None => std::fs::metadata(self.persistence.snapshot_path())
                .ok()?
                .len(),
        };
        (bytes <= self.disk_limits.max_snapshot_bytes).then_some(bytes)
    }

    /// The lowest index any other node (voter or learner) the log is kept for is known to
    /// hold; entries at or below it are not needed by any of them. `u64::MAX` if there are no
    /// such nodes. A peer being sent a snapshot counts, so the log after that snapshot stays.
    pub(super) fn slowest_peer_match(&self) -> u64 {
        self.membership
            .ids()
            .chain(self.learners.keys().copied())
            .filter(|&id| {
                id != self.config.id && !self.has_given_up_on(id) && !self.outrun.contains(&id)
            })
            .map(|id| self.leader_state.match_index.get(&id).copied().unwrap_or(0))
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Begins a transfer of the newest snapshot, if its file is open. It is checked once and
    /// shared by every follower being sent that snapshot, read a chunk at a time, and held open
    /// for the whole transfer, so a newer snapshot taken meanwhile cannot change what is half
    /// sent.
    fn start_snapshot_send(&self) -> Option<SnapshotSender> {
        let (index, term, file) = self.snapshot_cache.as_ref()?;
        // From the data on the disk a snapshot is written only to be sent. That can take longer
        // than it takes for the next checkpoint, so an older one will do if the log goes on
        // from there.
        let usable = *index == self.persistence.snapshot_base()
            || (self.kv_store.is_on_disk() && self.log.can_send_after(*index));
        usable.then(|| {
            let source: Arc<dyn raft_core::SnapshotSource> = file.clone();
            SnapshotSender::new(*index, *term, source, self.snapshot_window())
        })
    }

    /// How many chunks may be on their way to one follower at once. A quarter of its queue at
    /// most, so that a transfer does not push other messages out.
    fn snapshot_window(&self) -> u64 {
        let by_bytes = MAX_WINDOW_BYTES / self.config.snapshot_chunk_bytes.max(1);
        let by_queue = self.config.limits.channel_capacity / 4;
        MAX_WINDOW_CHUNKS.min(by_bytes).min(by_queue).max(1) as u64
    }

    /// Starts opening the snapshot file, unless that is already under way. It is read all the
    /// way through to check it (a snapshot damaged on this disk is not sent on), but not kept
    /// in memory.
    fn load_snapshot_to_send(&mut self) {
        if self.loading_snapshot {
            return;
        }
        self.loading_snapshot = true;
        let path = self.persistence.snapshot_path().to_path_buf();
        if let Some(checkpoint) = self.kv_store.last_checkpoint() {
            self.jobs.submit_beside(Box::new(move || {
                JobResult::Loaded(guarded(move || {
                    storage::SnapshotFile::temporary(checkpoint.write_snapshot(&path)?)
                }))
            }));
            return;
        }
        self.jobs.submit(Box::new(move || {
            JobResult::Loaded(guarded(move || storage::SnapshotFile::open_checked(&path)))
        }));
    }

    fn snapshot_loaded(
        &mut self,
        result: Result<(storage::SnapshotMetadata, storage::SnapshotFile), String>,
    ) {
        self.loading_snapshot = false;
        let (metadata, file) = match result {
            Ok(loaded) => loaded,
            Err(error) => {
                // The next heartbeat that finds a peer in need of it tries again.
                error!(%error, "a peer needs a snapshot but it cannot be read from disk");
                return;
            }
        };
        if self.volatile.role != Role::Leader {
            return;
        }
        self.snapshot_cache = Some((
            metadata.last_included_index,
            metadata.last_included_term,
            Arc::new(file),
        ));
        let mut waiting: Vec<NodeId> = self
            .peer_outboxes
            .keys()
            .copied()
            .filter(|id| !self.snapshot_sends.contains_key(id) && self.needs_snapshot(*id))
            .collect();
        waiting.sort_unstable();
        for peer_id in waiting {
            self.send_append_entries_to(peer_id, self.heartbeat_seq);
        }
    }

    /// Whether the entries this peer needs next are only in the snapshot any more.
    pub(super) fn needs_snapshot(&self, peer_id: NodeId) -> bool {
        let next_index = *self.leader_state.next_index.get(&peer_id).unwrap_or(&1);
        !self.log.can_send_after(next_index.saturating_sub(1))
    }

    /// Sends the peer as much of the snapshot as its window has room for, and at least
    /// something: every heartbeat round must reach every follower.
    pub(super) fn send_snapshot(&mut self, peer_id: NodeId, seq: u64) {
        let (term, me) = (self.persistent.current_term, self.config.id);
        if !self.snapshot_sends.contains_key(&peer_id) {
            let silent = self.is_silent(peer_id);
            let sender = (!silent).then(|| self.start_snapshot_send()).flatten();
            let Some(sender) = sender else {
                if !silent {
                    self.load_snapshot_to_send();
                }
                // Until it is read, or the peer answers at all, an empty first chunk: it tells
                // the follower that this leader is alive, and the real transfer begins at
                // offset 0 regardless.
                let index = self.persistence.snapshot_base();
                let keepalive = InstallSnapshotRequest {
                    term,
                    leader_id: me,
                    last_included_index: index,
                    last_included_term: self.log.term_at(index).unwrap_or(0),
                    offset: 0,
                    total_len: 0,
                    data: Vec::new(),
                    done: false,
                    seq,
                };
                self.send_to(peer_id, RpcMessage::InstallSnapshot(keepalive));
                return;
            };
            info!(
                peer_id,
                last_included_index = sender.last_included_index(),
                bytes = sender.total_len(),
                "peer is behind the start of the log - sending it a snapshot"
            );
            self.snapshot_sends.insert(peer_id, sender);
            // From here on the log after this snapshot is kept for it.
            self.outrun.remove(&peer_id);
        }
        if !self.stream_snapshot(peer_id, seq) {
            let probe = self.snapshot_sends[&peer_id].probe(term, me, seq);
            self.send_to(peer_id, RpcMessage::InstallSnapshot(probe));
        }
    }

    /// Sends the peer the chunks its window has room for. Returns whether there were any.
    fn stream_snapshot(&mut self, peer_id: NodeId, seq: u64) -> bool {
        let (term, me) = (self.persistent.current_term, self.config.id);
        let chunk_bytes = self.config.snapshot_chunk_bytes;
        let mut any = false;
        while let Some(sender) = self.snapshot_sends.get_mut(&peer_id) {
            let chunk = match sender.next_chunk(chunk_bytes, term, me, seq) {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(error) => {
                    // The file is open, so this is the disk failing. Start again later from a
                    // fresh look at the file.
                    error!(%error, peer_id, "could not read the snapshot being sent - stopping the transfer");
                    self.snapshot_sends.remove(&peer_id);
                    self.snapshot_cache = None;
                    break;
                }
            };
            any = true;
            let position = InstallSnapshotRequest {
                data: Vec::new(),
                ..chunk
            };
            if !self.send_to(
                peer_id,
                RpcMessage::InstallSnapshot(InstallSnapshotRequest {
                    data: chunk.data,
                    ..position.clone()
                }),
            ) {
                // Its queue is full: carry on from here later.
                if let Some(sender) = self.snapshot_sends.get_mut(&peer_id) {
                    sender.not_sent(&position);
                }
                break;
            }
        }
        any
    }

    /// Once per heartbeat interval: transfers that made no progress since the last one go back
    /// to what the follower confirmed, so a chunk or an answer that was lost is made up for.
    pub(super) fn tick_snapshot_sends(&mut self) {
        for sender in self.snapshot_sends.values_mut() {
            sender.tick();
        }
    }

    pub(super) fn handle_install_snapshot_response(
        &mut self,
        from: NodeId,
        resp: InstallSnapshotResponse,
    ) {
        if resp.term > self.persistent.current_term {
            self.step_down(resp.term);
            return;
        }
        if resp.term < self.persistent.current_term || self.volatile.role != Role::Leader {
            return;
        }
        // Any same-term answer proves the follower is reachable and recognises us.
        self.leader_state.record_ack(from, raft_core::clock::now());
        self.leader_state.record_ack_seq(from, resp.seq);

        let Some(sender) = self.snapshot_sends.get_mut(&from) else {
            return;
        };
        if sender.last_included_index() != resp.last_included_index {
            return; // an answer about a transfer that is over
        }
        if resp.installed {
            info!(
                peer_id = from,
                last_included_index = resp.last_included_index,
                "peer installed the snapshot"
            );
            apply_snapshot_installed(&mut self.leader_state, from, resp.last_included_index);
            self.snapshot_sends.remove(&from);
            self.advance_leader_commit();
            // Ordinary replication takes over from the entry after the snapshot.
            let seq = self.heartbeat_seq;
            self.send_append_entries_to(from, seq);
        } else if sender.acknowledge(resp.next_offset) {
            // Only a CHANGE of position sends more: a repeated answer (to a chunk that
            // was sent twice) must not make every duplicate multiply.
            let seq = self.heartbeat_seq;
            self.stream_snapshot(from, seq);
        }
    }

    /// Handles one chunk of a snapshot from the leader. Chunks are stored in a file as they
    /// arrive; once the snapshot is complete it is checked and decoded from that file by a job,
    /// and only then installed. Until it is, the answer is "all of it is here, not installed
    /// yet". The file outlives a restart: a transfer of the same snapshot carries on from it.
    pub(super) fn handle_install_snapshot(&mut self, from: NodeId, req: InstallSnapshotRequest) {
        let reply = |me: &Cluster, next_offset: u64, installed: bool| {
            RpcMessage::InstallSnapshotResponse(InstallSnapshotResponse {
                term: me.persistent.current_term,
                next_offset,
                installed,
                last_included_index: req.last_included_index,
                seq: req.seq,
            })
        };

        let term_before = self.persistent.current_term;
        let Some(is_new_term) =
            accept_leader_term(&mut self.persistent, &mut self.volatile, req.term)
        else {
            // A stale leader: answer with our term so it steps down.
            let answer = reply(self, 0, false);
            self.send_to(from, answer);
            return;
        };
        // The term must be durable before it is acknowledged, exactly as for an append.
        self.persist_hard_state();
        if req.term >= term_before {
            self.known_leader = Some(req.leader_id);
            self.pre_vote = None;
            self.volatile.last_heartbeat = raft_core::clock::now();
        }
        if is_new_term {
            self.vote_tally = None;
        }
        self.reset_election_deadline_if_follower();

        // Everything this snapshot covers is already committed here.
        if req.last_included_index <= self.volatile.commit_index {
            self.incoming_snapshot = None;
            storage::remove_partials_through(self.storage_dir(), self.volatile.commit_index);
            let answer = reply(self, req.total_len, true);
            self.send_to(from, answer);
            return;
        }

        if let Some(installing) = &mut self.installing {
            let this_one = installing.index == req.last_included_index
                && installing.term == req.last_included_term;
            if this_one {
                installing.from = from;
                installing.seq = req.seq;
            }
            // A different one has to wait until this one is done with.
            let answer = reply(self, if this_one { req.total_len } else { 0 }, false);
            self.send_to(from, answer);
            return;
        }

        // A leader that has not opened its snapshot yet sends an empty chunk with no size, to
        // show it is alive. It says nothing about any transfer.
        if req.total_len == 0 {
            let answer = reply(self, 0, false);
            self.send_to(from, answer);
            return;
        }

        let receiving = self
            .incoming_snapshot
            .as_ref()
            .is_some_and(|incoming| incoming.assembler.is_receiving(&req));
        if !receiving {
            self.incoming_snapshot = None;
            match self.open_incoming(&req) {
                Ok(Some(incoming)) => self.incoming_snapshot = Some(incoming),
                Ok(None) => {
                    warn!(
                        total_len = req.total_len,
                        "refusing a snapshot larger than the limit"
                    );
                    let answer = reply(self, 0, false);
                    self.send_to(from, answer);
                    return;
                }
                Err(error) => {
                    warn!(%error, "cannot store the snapshot being received");
                    let answer = reply(self, 0, false);
                    self.send_to(from, answer);
                    return;
                }
            }
        }

        let incoming = self.incoming_snapshot.as_mut().expect("set just above");
        if req.offset == 0 && incoming.assembler.received() > 0 {
            // A transfer that starts (again) while part of this snapshot is stored: from before
            // a restart, or from an earlier leader. Carry on from it if it is the same file.
            let have = incoming.assembler.received();
            if req.data.is_empty() {
                let answer = reply(self, 0, false); // nothing to compare yet: from the start
                self.send_to(from, answer);
                return;
            }
            match incoming.file.continues_with(&req.data) {
                Ok(true) => {
                    info!(
                        last_included_index = req.last_included_index,
                        have, "carrying on with a snapshot part of which is already here"
                    );
                    let answer = reply(self, have, false);
                    self.send_to(from, answer);
                    return;
                }
                Ok(false) => {
                    if let Err(error) = incoming.file.restart() {
                        warn!(%error, "cannot store the snapshot being received");
                        self.incoming_snapshot = None;
                        let answer = reply(self, 0, false);
                        self.send_to(from, answer);
                        return;
                    }
                    incoming.assembler.restart();
                }
                Err(error) => {
                    warn!(%error, "cannot read the snapshot being received");
                    self.incoming_snapshot = None;
                    let answer = reply(self, 0, false);
                    self.send_to(from, answer);
                    return;
                }
            }
        }

        let outcome = incoming
            .assembler
            .accept(req.offset, req.data.len(), req.done);
        if matches!(
            outcome,
            ChunkOutcome::Accepted { .. } | ChunkOutcome::Complete
        ) {
            if let Err(error) = incoming.file.append(req.offset, &req.data) {
                // Opened afresh with the next chunk, from whatever reached the file.
                warn!(%error, "cannot store the snapshot being received");
                self.incoming_snapshot = None;
                let answer = reply(self, 0, false);
                self.send_to(from, answer);
                return;
            }
            if let Some(handle) = incoming.file.sync_due() {
                sync_in_background(handle);
            }
        }
        let answer = match outcome {
            ChunkOutcome::Accepted { next_offset } => reply(self, next_offset, false),
            ChunkOutcome::Misaligned { expected } => reply(self, expected, false),
            ChunkOutcome::Invalid => {
                warn!("a snapshot chunk contradicted the transfer - starting it over");
                if incoming.file.restart().is_err() {
                    self.incoming_snapshot = None;
                } else {
                    incoming.assembler.restart();
                }
                reply(self, 0, false)
            }
            ChunkOutcome::Complete => {
                let Incoming { file, .. } = self.incoming_snapshot.take().expect("set above");
                self.installing = Some(Installing {
                    index: req.last_included_index,
                    term: req.last_included_term,
                    total_len: req.total_len,
                    from,
                    seq: req.seq,
                });
                let path = self.persistence.snapshot_path().to_path_buf();
                let data = self.config.data;
                self.jobs.submit(Box::new(move || {
                    JobResult::Received(guarded(move || {
                        // On the disk, then checked all the way through before it is decoded.
                        // Dropped on failure, which deletes it: the next transfer starts afresh.
                        let prepared = file.complete()?;
                        if let DataMode::Disk(options) = data {
                            // Into a new data file. Naming that is what will install it.
                            let dir = path.parent().unwrap_or(std::path::Path::new("."));
                            let (metadata, state) =
                                storage::import_snapshot_file(prepared.path(), dir, options)?;
                            return Ok(ReceivedSnapshot {
                                prepared: storage::name_state(&path, &state)?,
                                metadata,
                                state,
                            });
                        }
                        let (metadata, state) = storage::decode_snapshot_file(prepared.path())?;
                        Ok::<_, storage::SnapshotError>(ReceivedSnapshot {
                            prepared,
                            metadata,
                            state,
                        })
                    }))
                }));
                reply(self, req.total_len, false)
            }
        };
        self.send_to(from, answer);
    }

    /// Where this node keeps its storage.
    pub(super) fn storage_dir(&self) -> &std::path::Path {
        self.persistence
            .snapshot_path()
            .parent()
            .expect("the snapshot file is inside the storage directory")
    }

    /// The file for receiving this snapshot, with whatever of it is already stored there, or
    /// `None` if the snapshot is larger than this node accepts (then no file is made).
    fn open_incoming(&self, req: &InstallSnapshotRequest) -> std::io::Result<Option<Incoming>> {
        let (index, term, total) = (
            req.last_included_index,
            req.last_included_term,
            req.total_len,
        );
        if SnapshotAssembler::start(index, term, total).is_none() {
            return Ok(None);
        }
        let file = PartialSnapshot::open(self.storage_dir(), index, term, total)?;
        if !file.is_empty() {
            info!(
                last_included_index = index,
                have = file.len(),
                total,
                "found part of this snapshot already stored - carrying on from it"
            );
        }
        let assembler = SnapshotAssembler::resume(index, term, total, file.len())
            .expect("the size was accepted just above");
        Ok(Some(Incoming { assembler, file }))
    }

    /// A snapshot from the leader has been checked and written to disk (or could not be):
    /// installs it and tells the leader.
    fn snapshot_received(&mut self, result: Result<ReceivedSnapshot, String>) {
        let Some(installing) = self.installing.take() else {
            return;
        };
        if self.volatile.role == Role::Leader {
            // Elected meanwhile, so the log here already holds every committed entry.
            return;
        }
        let installed =
            result.and_then(|received| self.install(received, installing.index, installing.term));
        if let Err(reason) = &installed {
            warn!(%reason, "the snapshot received from the leader was not installed");
        }
        let answer = RpcMessage::InstallSnapshotResponse(InstallSnapshotResponse {
            term: self.persistent.current_term,
            next_offset: installed.as_ref().map_or(0, |()| installing.total_len),
            installed: installed.is_ok(),
            last_included_index: installing.index,
            seq: installing.seq,
        });
        self.send_to(installing.from, answer);
    }

    /// Replaces this node's state with a complete snapshot from the leader.
    ///
    /// It must describe exactly the snapshot the leader said it was sending. Then the disk is
    /// updated (snapshot first, then the log, see `Persistence::install_prepared_snapshot`) and
    /// only then the in-memory state, so a failure part way leaves memory untouched.
    fn install(
        &mut self,
        received: ReceivedSnapshot,
        index: u64,
        term: Term,
    ) -> Result<(), String> {
        let ReceivedSnapshot {
            prepared,
            metadata,
            state,
        } = received;
        if metadata.last_included_index != index || metadata.last_included_term != term {
            return Err(format!(
                "it describes index {} term {}, not the index {index} term {term} announced",
                metadata.last_included_index, metadata.last_included_term
            ));
        }
        if index <= self.volatile.commit_index {
            // Covered by entries that arrived meanwhile.
            self.free(state);
            return Ok(());
        }

        // Does the log already hold the snapshot's last entry? Then what follows it
        // is still valid and is kept; otherwise the whole log goes (Raft paper §7).
        let keep_suffix = index <= self.log.last_index() && self.log.term_at(index) == Some(term);
        let kept = if keep_suffix {
            self.log.entries_after(index)
        } else {
            Vec::new()
        };
        // Before its name is written down: a file nobody names is deleted at the next start, but
        // one that is named must not be deleted, whatever fails.
        state.keep_file();
        persist_must(
            self.persistence
                .install_prepared_snapshot(prepared, index, &kept),
            "snapshot install",
        );

        // Freeing millions of keys takes a while too.
        let replaced = std::mem::replace(&mut self.kv_store, state);
        replaced.retire_file();
        self.free(replaced);
        self.data_file_bytes = self.kv_store.data_file_bytes().unwrap_or(0);
        self.log.install_snapshot_point(index, term);
        self.volatile.commit_index = index;
        self.volatile.last_applied = index;

        // The membership is the snapshot's, plus any configuration entries kept after it.
        let mut history = ConfigHistory::new(metadata.membership);
        for entry in self.log.entries_after(self.log.base_index()) {
            if let Some(change) = config_change_of(&entry.command) {
                history.record(entry.index, change);
            }
        }
        self.history = history;
        self.refresh_membership();
        self.drop_peers_outside_membership();

        self.snapshots_installed += 1;
        self.snapshot_retry_after = 0;
        info!(
            index,
            kept_log_after_it = keep_suffix,
            "installed a snapshot from the leader"
        );
        Ok(())
    }
}
