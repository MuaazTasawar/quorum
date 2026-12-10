//! Snapshots and log compaction, and the InstallSnapshot transfer in both directions.

use super::*;

impl Cluster {
    /// Takes a snapshot once enough entries have been applied since the last one,
    /// then trims whatever part of the log is safe to discard.
    ///
    /// A snapshot is optional: it only saves disk and replay time. So a failure to
    /// write one is logged and retried later, never fatal, unlike a failed write of
    /// the log itself.
    pub(super) fn maybe_snapshot(&mut self) {
        let threshold = self.config.snapshot_threshold;
        if threshold == 0 {
            return;
        }
        let applied = self.volatile.last_applied;
        let last_snapshot = self.persistence.snapshot_base();
        if applied >= last_snapshot + threshold && applied >= self.snapshot_retry_after {
            self.take_snapshot(applied);
        }
        self.compact_log();
    }

    /// Snapshots the state machine as of `index`, which must be what it has applied.
    pub(super) fn take_snapshot(&mut self, index: u64) {
        let Some(term) = self.log.term_at(index) else {
            return;
        };
        let metadata = storage::SnapshotMetadata {
            last_included_index: index,
            last_included_term: term,
            membership: self.history.membership_at(index),
        };
        let started = Instant::now();
        match self
            .persistence
            .save_snapshot_only(metadata, &self.kv_store)
        {
            Ok(()) => {
                self.snapshot_write.observe(started.elapsed());
                self.snapshots_taken += 1;
                info!(
                    index,
                    keys = self.kv_store.len(),
                    took_ms = started.elapsed().as_millis() as u64,
                    "snapshot taken"
                );
            }
            Err(e) => {
                error!(error = %e, index, "could not write a snapshot - carrying on without one");
                self.snapshot_retry_after = index + self.config.snapshot_threshold;
            }
        }
    }

    /// Discards the part of the log that the newest snapshot covers and nobody
    /// needs, keeping `snapshot_retain` entries behind the snapshot.
    ///
    /// A leader additionally keeps everything its slowest peer, learners included,
    /// has not yet confirmed: that peer is caught up by sending it log entries, and
    /// entries thrown away cannot be sent.
    pub(super) fn compact_log(&mut self) {
        let snapshot_index = self.persistence.snapshot_base();
        if snapshot_index <= self.log.base_index() {
            return;
        }
        let mut upto = snapshot_index.saturating_sub(self.config.snapshot_retain);
        if self.volatile.role == Role::Leader {
            upto = upto.min(self.slowest_peer_match());
        }
        if upto <= self.log.base_index() {
            return;
        }
        match self.persistence.compact_log_through(upto) {
            Ok(()) => {
                self.log
                    .compact_through(upto)
                    .expect("only entries that exist are compacted");
                self.history.compact_through(upto);
                debug!(upto, "log compacted");
            }
            Err(e) => {
                error!(error = %e, upto, "could not trim the log - it will be retried");
            }
        }
    }

    /// The lowest index any other node (voter or learner) is known to hold; entries
    /// at or below it have been replicated everywhere. `u64::MAX` if there are no
    /// other nodes.
    pub(super) fn slowest_peer_match(&self) -> u64 {
        self.membership
            .ids()
            .chain(self.learners.keys().copied())
            .filter(|&id| id != self.config.id)
            .map(|id| self.leader_state.match_index.get(&id).copied().unwrap_or(0))
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Begins a transfer of the newest snapshot. The bytes are read once and shared by
    /// every follower being sent that snapshot, and kept for the whole transfer, so a
    /// newer snapshot taken meanwhile cannot change what is half sent.
    pub(super) fn start_snapshot_send(&mut self) -> Option<SnapshotSender> {
        let snapshot_index = self.persistence.snapshot_base();
        if let Some((index, term, data)) = &self.snapshot_cache {
            if *index == snapshot_index {
                return Some(SnapshotSender::new(*index, *term, data.clone()));
            }
        }
        let bytes = match self.persistence.read_snapshot_bytes() {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                error!("a peer needs a snapshot but this node has none on disk");
                return None;
            }
            Err(e) => {
                error!(error = %e, "could not read the snapshot to send it");
                return None;
            }
        };
        // Reading it also checks it: a snapshot damaged on this disk is not sent on.
        let metadata = match storage::peek_snapshot_metadata(&bytes) {
            Ok(metadata) => metadata,
            Err(e) => {
                error!(error = %e, "the snapshot on disk is damaged - not sending it");
                return None;
            }
        };
        let data = Arc::new(bytes);
        let (index, term) = (metadata.last_included_index, metadata.last_included_term);
        self.snapshot_cache = Some((index, term, data.clone()));
        Some(SnapshotSender::new(index, term, data))
    }

    /// Sends the chunk of the snapshot the peer is up to. Called on every heartbeat
    /// tick, so a chunk or its answer that was lost is simply sent again; the
    /// follower resumes from wherever it really is.
    pub(super) fn send_snapshot_chunk(&mut self, peer_id: NodeId, seq: u64) {
        if !self.snapshot_sends.contains_key(&peer_id) {
            let Some(sender) = self.start_snapshot_send() else {
                return;
            };
            info!(
                peer_id,
                last_included_index = sender.last_included_index(),
                bytes = sender.total_len(),
                "peer is behind the start of the log - sending it a snapshot"
            );
            self.snapshot_sends.insert(peer_id, sender);
        }
        let request = self.snapshot_sends[&peer_id].next_chunk(
            self.config.snapshot_chunk_bytes,
            self.persistent.current_term,
            self.config.id,
            seq,
        );
        self.send_to(peer_id, RpcMessage::InstallSnapshot(request));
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
        self.leader_state
            .record_ack(from, std::time::Instant::now());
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
            self.send_snapshot_chunk(from, seq);
        }
    }

    /// Handles one chunk of a snapshot from the leader. The snapshot is assembled in
    /// memory and installed only once it is complete and has passed its checksum.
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
            self.volatile.last_heartbeat = std::time::Instant::now();
        }
        if is_new_term {
            self.vote_tally = None;
        }
        self.reset_election_deadline_if_follower();

        // Everything this snapshot covers is already committed here.
        if req.last_included_index <= self.volatile.commit_index {
            self.incoming_snapshot = None;
            let answer = reply(self, req.total_len, true);
            self.send_to(from, answer);
            return;
        }

        if req.offset == 0 {
            // The start of a transfer: whatever was half received is abandoned.
            self.incoming_snapshot = SnapshotAssembler::start(
                req.last_included_index,
                req.last_included_term,
                req.total_len,
            );
            if self.incoming_snapshot.is_none() {
                warn!(
                    total_len = req.total_len,
                    "refusing a snapshot larger than the limit"
                );
                let answer = reply(self, 0, false);
                self.send_to(from, answer);
                return;
            }
        } else if !self
            .incoming_snapshot
            .as_ref()
            .is_some_and(|a| a.is_receiving(&req))
        {
            // Not part of a transfer this node knows about (it restarted, or the leader
            // moved on to a different snapshot): ask for it from the start.
            self.incoming_snapshot = None;
            let answer = reply(self, 0, false);
            self.send_to(from, answer);
            return;
        }

        let outcome = self
            .incoming_snapshot
            .as_mut()
            .expect("set just above")
            .accept(req.offset, &req.data, req.done);
        let answer = match outcome {
            ChunkOutcome::Accepted { next_offset } => reply(self, next_offset, false),
            ChunkOutcome::Misaligned { expected } => reply(self, expected, false),
            ChunkOutcome::Invalid => {
                warn!("a snapshot chunk contradicted the transfer - starting it over");
                self.incoming_snapshot = None;
                reply(self, 0, false)
            }
            ChunkOutcome::Complete(bytes) => {
                self.incoming_snapshot = None;
                match self.install_received_snapshot(
                    bytes,
                    req.last_included_index,
                    req.last_included_term,
                ) {
                    Ok(()) => reply(self, req.total_len, true),
                    Err(reason) => {
                        warn!(%reason, "the snapshot received from the leader was not installed");
                        reply(self, 0, false)
                    }
                }
            }
        };
        self.send_to(from, answer);
    }

    /// Replaces this node's state with a complete snapshot from the leader.
    ///
    /// Checked first: the bytes must pass their checksum and describe exactly the
    /// snapshot the leader said it was sending. Then the disk is updated (snapshot
    /// first, then the log, see `Persistence::install_snapshot_bytes`) and only then
    /// the in-memory state, so a failure part way leaves memory untouched.
    pub(super) fn install_received_snapshot(
        &mut self,
        bytes: Vec<u8>,
        index: u64,
        term: Term,
    ) -> Result<(), String> {
        let (metadata, state) = storage::decode_snapshot(&bytes).map_err(|e| e.to_string())?;
        if metadata.last_included_index != index || metadata.last_included_term != term {
            return Err(format!(
                "it describes index {} term {}, not the index {index} term {term} announced",
                metadata.last_included_index, metadata.last_included_term
            ));
        }
        if index <= self.volatile.commit_index {
            return Ok(()); // already covered
        }

        // Does the log already hold the snapshot's last entry? Then what follows it
        // is still valid and is kept; otherwise the whole log goes (Raft paper §7).
        let keep_suffix = index <= self.log.last_index() && self.log.term_at(index) == Some(term);
        persist_must(
            self.persistence
                .install_snapshot_bytes(&bytes, &metadata, keep_suffix),
            "snapshot install",
        );

        self.kv_store = state;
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
