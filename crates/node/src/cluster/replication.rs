//! Log replication from the leader side, the WAL mirror of the in-memory log, commit-index
//! advancement and applying committed entries to the state machine.

use super::*;

impl Cluster {
    /// Recomputes commit_index from the followers' reported match_index values
    /// (plus the leader's own log tail) and advances it if a majority now holds
    /// a current-term entry.
    pub(super) fn advance_leader_commit(&mut self) {
        if let Some(new_commit) = advance_commit_index(
            &self.leader_state,
            &self.log,
            self.persistent.current_term,
            self.config.id,
            &self.membership,
            self.log.last_index(),
        ) {
            self.volatile.commit_index = new_commit;
        }
    }

    /// Durably appends the entry at `index` (already in the in-memory log) to
    /// the WAL. Used for entries this node creates itself as leader.
    pub(super) fn append_to_wal(&mut self, index: u64) {
        if let Some(entry) = self.log.get(index) {
            let started = Instant::now();
            persist_must(self.persistence.append(entry), "log append");
            self.wal_append.observe(started.elapsed());
        }
    }

    /// What a leader does every heartbeat interval.
    pub(super) fn heartbeat_tick(&mut self) {
        self.check_quorum(); // may step down
        if self.volatile.role == Role::Leader {
            self.prune_abandoned_requests();
            self.tick_snapshot_sends();
            self.give_up_on_silent_peers();
            self.find_outrun_peers();
            let logged = self.log_expired_keys() | self.log_higher_version();
            self.broadcast_append_entries();
            if logged {
                // A cluster of one gets no answer that would trigger this.
                self.advance_leader_commit();
            }
        }
    }

    /// Sends AppendEntries (which doubles as a heartbeat) to every peer. Each call
    /// is one numbered "round"; followers echo the number back.
    pub(super) fn broadcast_append_entries(&mut self) {
        self.heartbeat_seq += 1;
        let seq = self.heartbeat_seq;
        let peer_ids: Vec<NodeId> = self.peer_outboxes.keys().copied().collect();
        for peer_id in peer_ids {
            self.send_append_entries_to(peer_id, seq);
        }
        if self.snapshot_sends.is_empty() {
            self.snapshot_cache = None;
        }
    }

    /// Sends one peer what it needs next: the log entries after what it has and what is already
    /// on its way to it, in a message of bounded size, or, if those entries have been compacted
    /// away, the next piece of the snapshot. Always sends something: every round must reach every
    /// follower. With too much unconfirmed already, that is a message without entries, which
    /// carries the commit index and asks the follower where it is.
    pub(super) fn send_append_entries_to(&mut self, peer_id: NodeId, seq: u64) {
        if self.needs_snapshot(peer_id) {
            // Entries before this node's log starts exist only in its snapshot. Only
            // voters and learners are worth the trouble: a node that is on its way out
            // of the cluster is not sent a snapshot.
            if self.membership.contains(peer_id) || self.learners.contains_key(&peer_id) {
                self.send_snapshot(peer_id, seq);
            }
            return;
        }
        // The peer is within reach of the log again, so any transfer is over.
        self.snapshot_sends.remove(&peer_id);
        let next_index = *self.leader_state.next_index.get(&peer_id).unwrap_or(&1);
        let flow = self.leader_state.flow.entry(peer_id).or_default();
        let max_bytes = if flow.has_room() {
            self.config.limits.max_append_bytes
        } else {
            0
        };
        let req = build_append_entries(
            &self.persistent,
            &self.log,
            self.config.id,
            flow.first_to_send(next_index),
            self.volatile.commit_index,
            seq,
            max_bytes,
        );
        let last_sent = req.entries.last().map(|e| e.index);
        if self.send_to(peer_id, RpcMessage::AppendEntries(req)) {
            if let Some(last) = last_sent {
                self.leader_state
                    .flow
                    .entry(peer_id)
                    .or_default()
                    .sent(last);
            }
        }
    }

    /// After a follower's answer: sends it more straight away if there is more it should have
    /// and room for it, rather than waiting for the next write or heartbeat. That is what keeps a
    /// follower catching up at the speed of its round trips, now that each message is bounded.
    /// That includes a refusal: it empties the window and moves the start back to entries this
    /// node holds, so it is sent again from where the follower is.
    pub(super) fn continue_replication(&mut self, peer_id: NodeId) {
        let next_index = *self.leader_state.next_index.get(&peer_id).unwrap_or(&1);
        let flow = self.leader_state.flow.entry(peer_id).or_default();
        let more = flow.has_room() && flow.first_to_send(next_index) <= self.log.last_index();
        if more {
            self.send_append_entries_to(peer_id, self.heartbeat_seq);
        }
    }

    pub(super) fn apply_committed_entries(&mut self) {
        while self.volatile.last_applied < self.volatile.commit_index {
            // Wait for the checkpoint that is under way, or about to be.
            if self.disk_is_behind() {
                break;
            }
            let next_index = self.volatile.last_applied + 1;
            let Some(entry) = self.log.get(next_index) else {
                break;
            };
            let result = match Command::decode(&entry.command) {
                Ok(command) => {
                    versions::halt_if_unsupported(&command, next_index);
                    let removed = match command.config_change() {
                        Some(ConfigChange::Remove { id }) => Some(id),
                        _ => None,
                    };
                    let outcome = self.kv_store.apply_entry(next_index, &command);
                    if let Some(id) = removed {
                        self.forget_removed_peer(id);
                    }
                    outcome
                }
                Err(e) => {
                    // Skipping it would leave this node with other data than the rest of the
                    // cluster, answering reads as if nothing were wrong. The entry stays in the
                    // log, so a build that knows the command carries on from here.
                    error!(
                        error = %e,
                        index = next_index,
                        "cannot read a committed command - halting node. It was probably written \
                         by a newer version: start this node with that version"
                    );
                    panic!("fatal: cannot read the committed command at index {next_index}: {e}");
                }
            };
            self.volatile.last_applied = next_index;

            if let Some(respond_to) = self.pending_commands.remove(&next_index) {
                let _ = respond_to.send(match result {
                    ApplyOutcome::Applied(previous) => ClientCommandResult::Applied(previous),
                    ApplyOutcome::Duplicate => ClientCommandResult::Duplicate,
                    ApplyOutcome::Conflict(failed_check) => {
                        ClientCommandResult::Conflict { failed_check }
                    }
                    ApplyOutcome::SessionRegistered(id) => ClientCommandResult::SessionOpened(id),
                    ApplyOutcome::SessionUnknown => ClientCommandResult::SessionUnknown,
                    ApplyOutcome::SessionFull => ClientCommandResult::SessionFull,
                });
            }
        }
    }
}
