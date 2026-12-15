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
            self.broadcast_append_entries();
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

    /// Sends one peer what it needs next: the log entries after its `next_index`, or,
    /// if those entries have been compacted away, the next piece of the snapshot.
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
        let req = build_append_entries(
            &self.persistent,
            &self.log,
            self.config.id,
            next_index,
            self.volatile.commit_index,
            seq,
        );
        self.send_to(peer_id, RpcMessage::AppendEntries(req));
    }

    pub(super) fn apply_committed_entries(&mut self) {
        while self.volatile.last_applied < self.volatile.commit_index {
            let next_index = self.volatile.last_applied + 1;
            let Some(entry) = self.log.get(next_index) else {
                break;
            };
            let result = match Command::decode(&entry.command) {
                Ok(command) => {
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
                    warn!(error = %e, "failed to decode committed command");
                    ApplyOutcome::Applied(None)
                }
            };
            self.volatile.last_applied = next_index;

            if let Some(respond_to) = self.pending_commands.remove(&next_index) {
                let _ = respond_to.send(match result {
                    ApplyOutcome::Applied(previous) => ClientCommandResult::Applied(previous),
                    ApplyOutcome::Duplicate => ClientCommandResult::Duplicate,
                    ApplyOutcome::SessionRegistered(id) => ClientCommandResult::SessionOpened(id),
                    ApplyOutcome::SessionUnknown => ClientCommandResult::SessionUnknown,
                    ApplyOutcome::SessionFull => ClientCommandResult::SessionFull,
                });
            }
        }
    }
}
