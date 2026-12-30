//! Inbound Raft RPCs: dispatching each message to its handler, failing waiting requests when
//! leadership is lost, and sending to peers.

use super::*;

impl Cluster {
    /// Handles one inbound RPC. Leadership can be lost inside almost any handler
    /// (a higher term arriving in a vote request, an append, or either response),
    /// so rather than patching every path this wrapper checks for the transition
    /// once, afterwards, and fails the writes that were waiting on this node.
    pub(super) fn handle_rpc(&mut self, from: NodeId, msg: RpcMessage) {
        // A message that names another node as its sender is not believed: with peer TLS the
        // connection's node is proven by its certificate, and a node must not be able to ask
        // for votes, or lead, in another node's name.
        if let Some(claimed) = msg.claimed_sender() {
            if claimed != from {
                warn!(
                    from,
                    claimed, "dropped a message that names another node as its sender"
                );
                return;
            }
        }
        let was_leader = self.volatile.role == Role::Leader;
        self.dispatch_rpc(from, msg);
        if was_leader && self.volatile.role != Role::Leader {
            // Whoever we were told about by the message that deposed us (an append
            // from the new leader) has already been recorded as `known_leader`. If
            // nothing named a new leader, the only name we hold is our own, and
            // pointing clients at ourselves would just bounce them straight back.
            if self.known_leader == Some(self.config.id) {
                self.known_leader = None;
            }
            self.abort_pending_requests();
        }
    }

    /// Answers everything still waiting on this node once it is no longer leader.
    ///
    /// Writes get `LeadershipLost`: their outcome is genuinely unknown, because the
    /// entry may yet be committed by the next leader. Reads get `NotLeader`: a read
    /// has no side effect to be unsure about, and "I am not the leader" is simply
    /// true now, so the client is redirected like any other request to a follower.
    /// Without this, a deposed leader would leave its clients waiting forever.
    pub(super) fn abort_pending_requests(&mut self) {
        // Only ever reached when this node has just stopped being leader.
        self.leadership_lost += 1;
        if !self.pending_commands.is_empty() {
            info!(
                pending = self.pending_commands.len(),
                "lost leadership - failing writes that were waiting on this node"
            );
            for (_, respond_to) in self.pending_commands.drain() {
                let _ = respond_to.send(ClientCommandResult::LeadershipLost);
            }
        }
        // A membership change in flight is answered like a write: the entry (if it
        // was logged) may still be committed by the next leader, so the outcome is
        // unknown. Learners are this leader's alone; the next leader starts afresh.
        if let Some(pending) = self.pending_admin.take() {
            info!("lost leadership - failing the membership change that was in progress");
            let _ = pending.respond_to.send(AdminResult::LeadershipLost);
        }
        self.refuse_read_indexes();
        self.drop_learners();
        // Snapshot transfers are this leader's alone; the next leader starts its own.
        self.snapshot_sends.clear();
        self.outrun.clear();
        self.snapshot_cache = None;
        if !self.pending_reads.is_empty() {
            info!(
                pending = self.pending_reads.len(),
                "lost leadership - redirecting reads that were waiting on this node"
            );
            let leader_hint = self.known_leader;
            for read in self.pending_reads.drain(..) {
                let _ = read.respond_to.send(QueryResult::NotLeader { leader_hint });
            }
        }
    }

    /// Drops bookkeeping for requests whose caller has already gone away (an HTTP
    /// request that timed out, or a client that disconnected). A write's log entry
    /// stays and is committed or discarded as usual; only the reply slot is
    /// released, so an unreachable majority cannot make these queues grow forever.
    pub(super) fn prune_abandoned_requests(&mut self) {
        self.pending_commands
            .retain(|_, respond_to| !respond_to.is_closed());
        self.pending_reads
            .retain(|read| !read.respond_to.is_closed());
    }

    pub(super) fn dispatch_rpc(&mut self, from: NodeId, msg: RpcMessage) {
        match msg {
            RpcMessage::Hello {
                node_id: _,
                supports,
                allows,
            } => self.node_announced(from, versions::Announced { supports, allows }),

            RpcMessage::TimeoutNow(req) => self.take_over(req),

            RpcMessage::ReadIndex(req) => self.handle_read_index_request(from, req),
            RpcMessage::ReadIndexResponse(resp) => self.handle_read_index_response(resp),

            RpcMessage::RequestVote(req) if !self.membership.contains(req.candidate_id) => {
                // A node that is not a voting member (a removed server that never
                // heard, or one not yet admitted) has no business starting an
                // election. Refuse WITHOUT looking at its term, or a stale server
                // could depose a healthy leader just by timing out (dissertation §4.2.3).
                self.send_to(
                    from,
                    RpcMessage::RequestVoteResponse(RequestVoteResponse {
                        term: self.persistent.current_term,
                        vote_granted: false,
                    }),
                );
            }

            RpcMessage::PreVote(req) if !self.membership.contains(req.candidate_id) => {
                self.send_to(
                    from,
                    RpcMessage::PreVoteResponse(PreVoteResponse {
                        term: self.persistent.current_term,
                        vote_granted: false,
                        request_term: req.term,
                    }),
                );
            }

            RpcMessage::RequestVote(req) => {
                let resp =
                    handle_request_vote(&mut self.persistent, &mut self.volatile, &self.log, &req);
                // The vote (and any term bump) must be on disk BEFORE the reply
                // leaves this node, or a crash could make us forget it.
                self.persist_hard_state();
                if resp.vote_granted {
                    // Granting a vote counts as contact (it is what stops us
                    // granting pre-votes to a rival right afterwards). Stamp it
                    // only now that the vote is durable: if the disk was slow, the
                    // time spent writing must not make the contact look stale.
                    self.volatile.last_heartbeat = raft_core::clock::now();
                }
                self.reset_election_deadline_if_follower();
                self.send_to(from, RpcMessage::RequestVoteResponse(resp));
            }

            RpcMessage::RequestVoteResponse(resp) => {
                if resp.term > self.persistent.current_term {
                    self.step_down(resp.term);
                    return;
                }
                if self.volatile.role != Role::Candidate {
                    return; // stale response from a completed/abandoned election
                }
                if resp.vote_granted {
                    let became_leader = self
                        .vote_tally
                        .as_mut()
                        .map(|tally| {
                            tally.record_vote(from);
                            tally.has_majority()
                        })
                        .unwrap_or(false);
                    if became_leader {
                        self.become_leader();
                    }
                }
            }

            RpcMessage::PreVote(req) => {
                // Read-only by construction: no term change, no vote recorded, no
                // timer reset, nothing to persist. Answering must never have side
                // effects, or a disruptive node could use it to suppress elections.
                let resp =
                    handle_pre_vote(&self.persistent, &self.log, &req, self.leader_is_active());
                self.send_to(from, RpcMessage::PreVoteResponse(resp));
            }

            RpcMessage::PreVoteResponse(resp) => {
                if resp.term > self.persistent.current_term {
                    // Someone is already in a newer term: we are the stale one.
                    self.step_down(resp.term);
                    return;
                }
                let won = match self.pre_vote.as_mut() {
                    // Ignore a denial, or a late answer to an earlier round.
                    Some(round) if resp.vote_granted && resp.request_term == round.term => {
                        round.tally.record_vote(from);
                        round.tally.has_majority()
                    }
                    _ => false,
                };
                if won {
                    self.begin_election();
                }
            }

            RpcMessage::AppendEntries(mut req) => {
                if self.disk_is_behind() {
                    // To the leader it looks as if they were lost: it sends them again.
                    req.entries.clear();
                }
                let term_before = self.persistent.current_term;
                let is_new_term = req.term > term_before;
                let leader_id = req.leader_id;
                let (resp, effect) = handle_append_entries(
                    &mut self.persistent,
                    &mut self.volatile,
                    &mut self.log,
                    &req,
                );

                // Everything below must be durable BEFORE we acknowledge. First the
                // term (an AppendEntries from a newer term bumps it)...
                self.persist_hard_state();
                // ...then mirror exactly what happened to the in-memory log onto
                // disk. A conflict truncates the WAL suffix too; entries we
                // already had are never re-appended.
                if let Some(from_index) = effect.truncated_from {
                    persist_must(self.persistence.truncate_from(from_index), "log truncate");
                }
                // One fsync for the whole batch, however many entries it carries. A
                // heartbeat carries none and writes nothing, so it is not timed: its
                // near-zero "duration" would swamp the real appends in the histogram.
                let started = Instant::now();
                persist_must(
                    self.persistence.append_batch(&effect.appended),
                    "log append",
                );
                if !effect.appended.is_empty() {
                    self.wal_append.observe(started.elapsed());
                }

                // A configuration entry is in effect as soon as it is in the log,
                // and one that was truncated away must stop counting.
                self.track_config_entries(effect.truncated_from, &effect.appended);

                // Any request from a current-or-newer term comes from the
                // legitimate leader, even if its log didn't match ours - so
                // clients hitting this follower get a useful leader_hint.
                if req.term >= term_before {
                    self.known_leader = Some(leader_id);
                    // A live leader exists, so there is nothing to elect.
                    self.pre_vote = None;
                    // Record the contact NOW, after the durable writes above. The
                    // raft-core handler stamped it before they ran, so a slow disk
                    // (persisting the term alone costs two fsyncs and a rename)
                    // could make a contact from this very moment look older than
                    // the minimum election timeout, and this node would then grant
                    // pre-votes against a leader that is working fine.
                    self.volatile.last_heartbeat = raft_core::clock::now();
                }
                if is_new_term {
                    self.vote_tally = None;
                }
                self.reset_election_deadline_if_follower();
                self.send_to(from, RpcMessage::AppendEntriesResponse(resp));
            }

            RpcMessage::InstallSnapshot(req) => self.handle_install_snapshot(from, req),

            RpcMessage::InstallSnapshotResponse(resp) => {
                self.handle_install_snapshot_response(from, resp)
            }

            RpcMessage::AppendEntriesResponse(resp) => {
                if resp.term > self.persistent.current_term {
                    self.step_down(resp.term);
                    return;
                }
                // A response stamped with an older term answers a request from
                // a previous leadership of this node. The log may have changed
                // since, so what it reports no longer says anything reliable.
                if resp.term < self.persistent.current_term {
                    return;
                }
                if self.volatile.role != Role::Leader {
                    return;
                }
                // Any same-term answer, even a rejection, proves this follower is
                // reachable and still recognises us as its leader.
                self.leader_state.record_ack(from, raft_core::clock::now());
                // And it names the heartbeat round it answered, which is what lets
                // a waiting read prove leadership (see `complete_ready_reads`).
                self.leader_state.record_ack_seq(from, resp.seq);
                handle_append_entries_response(&mut self.leader_state, from, &resp);
                self.advance_leader_commit();
                if self.volatile.role == Role::Leader {
                    self.continue_replication(from);
                }
            }
        }
    }

    /// Queues a message for a peer without ever waiting. If that peer's queue is
    /// full (it is down, or too slow to keep up) the message is dropped. That is
    /// safe: Raft is built to tolerate lost messages, and the leader resends what
    /// matters on its next heartbeat. What must never happen is the event loop
    /// stalling on one slow peer while the rest of the cluster waits.
    ///
    /// Returns whether the message was queued.
    pub(super) fn send_to(&mut self, peer_id: NodeId, msg: RpcMessage) -> bool {
        let Some(tx) = self.peer_outboxes.get(&peer_id) else {
            return false;
        };
        match tx.try_send(msg) {
            Ok(()) => return true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.dropped_messages += 1;
                // Log on the 1st, 2nd, 4th, 8th... drop: visible, but not a flood.
                if self.dropped_messages.is_power_of_two() {
                    warn!(
                        peer_id,
                        dropped_total = self.dropped_messages,
                        "peer queue full - dropping messages to it"
                    );
                }
            }
            // The peer's connection task is gone (node shutting down).
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
        false
    }
}
