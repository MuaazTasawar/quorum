//! Single-server membership changes through the log, learner catch-up, and keeping peer
//! connections in step with the current membership.

use super::*;

impl Cluster {
    /// Why a membership change cannot be started right now, if it cannot.
    ///
    /// Two rules make single-server changes safe. Only ONE change may be in flight,
    /// so any majority of the old configuration overlaps any majority of the new
    /// one. And a new leader must first commit an entry of its own term (its no-op),
    /// because until then it cannot know whether the configuration it sees in its log
    /// has itself been committed.
    pub(super) fn admin_rejection(&self, change: &MembershipChange) -> Option<AdminRejection> {
        let change_in_log_uncommitted = self
            .history
            .last_change_index()
            .is_some_and(|index| index > self.volatile.commit_index);
        if self.pending_admin.is_some() || change_in_log_uncommitted {
            return Some(AdminRejection::ChangeInProgress);
        }
        if self.volatile.commit_index < self.noop_index {
            return Some(AdminRejection::NotReady);
        }
        match change {
            MembershipChange::Add { id, addr } => {
                if addr.trim().is_empty() {
                    Some(AdminRejection::BadAddress)
                } else if self.membership.contains(*id) {
                    Some(AdminRejection::AlreadyMember)
                } else {
                    None
                }
            }
            MembershipChange::Remove { id } => {
                if !self.membership.contains(*id) {
                    Some(AdminRejection::NotMember)
                } else if self.membership.len() == 1 {
                    Some(AdminRejection::LastMember)
                } else {
                    None
                }
            }
        }
    }

    pub(super) fn handle_client_admin(&mut self, admin: ClientAdmin) {
        if self.volatile.role != Role::Leader {
            let _ = admin.respond_to.send(AdminResult::NotLeader {
                leader_hint: self.known_leader,
            });
            return;
        }
        if let Some(rejection) = self.admin_rejection(&admin.change) {
            let _ = admin.respond_to.send(AdminResult::Rejected(rejection));
            return;
        }

        match admin.change {
            MembershipChange::Add { id, addr } => {
                info!(id, %addr, "adding a member: bringing it up to date as a learner first");
                // Open the connection and start replicating to it, but do NOT let it
                // vote or count toward any majority yet.
                let outbox = (self.connector)(id, &addr);
                self.peer_outboxes.insert(id, outbox);
                self.leader_state
                    .next_index
                    .insert(id, self.log.last_index() + 1);
                self.leader_state.match_index.insert(id, 0);
                self.leader_state.last_ack.remove(&id);
                self.leader_state.ack_seq.remove(&id);
                self.learners.insert(id, addr.clone());
                self.pending_admin = Some(PendingAdmin {
                    respond_to: admin.respond_to,
                    stage: AdminStage::CatchingUp {
                        id,
                        addr,
                        deadline: Instant::now() + self.config.catch_up_timeout,
                        progress: LearnerProgress::default(),
                    },
                });
                self.broadcast_append_entries();
            }
            MembershipChange::Remove { id } => {
                info!(id, "removing a member");
                let index = self.append_config_entry(Command::RemoveNode { id });
                self.pending_admin = Some(PendingAdmin {
                    respond_to: admin.respond_to,
                    stage: AdminStage::Committing {
                        index,
                        removes_self: id == self.config.id,
                    },
                });
                self.broadcast_append_entries();
                // The new, smaller configuration is already in effect, and it may
                // be satisfied by what is already replicated.
                self.advance_leader_commit();
            }
        }
    }

    /// Moves the in-flight membership change along. Run after every event, because
    /// what it waits for (a learner catching up, an entry committing) is changed by
    /// ordinary replication traffic.
    pub(super) fn drive_admin(&mut self) {
        let Some(pending) = self.pending_admin.take() else {
            return;
        };
        if self.volatile.role != Role::Leader {
            // Leadership was lost; `abort_pending_requests` answers the caller.
            self.pending_admin = Some(pending);
            return;
        }
        let PendingAdmin { respond_to, stage } = pending;

        match stage {
            AdminStage::CatchingUp {
                id,
                addr,
                mut deadline,
                mut progress,
            } => {
                if self.is_too_old(id) {
                    warn!(
                        id,
                        "the new node runs a version that this cluster has left behind"
                    );
                    self.drop_learner(id);
                    let _ = respond_to.send(AdminResult::Rejected(AdminRejection::TooOld));
                    return;
                }
                let now_at = self.learner_progress(id);
                if now_at > progress || self.learner_is_busy(id) {
                    deadline = Instant::now() + self.config.catch_up_timeout;
                    progress = progress.max(now_at);
                }
                if respond_to.is_closed() || Instant::now() >= deadline {
                    // The caller gave up, or the node has stopped catching up. Nothing was
                    // logged, so there is nothing to undo but the learner itself.
                    warn!(id, "new node did not catch up in time - abandoning the add");
                    self.drop_learner(id);
                    let _ = respond_to.send(AdminResult::Rejected(AdminRejection::CatchUpFailed));
                    return;
                }
                let matched = self.leader_state.match_index.get(&id).copied().unwrap_or(0);
                if matched >= self.volatile.commit_index {
                    info!(
                        id,
                        matched, "learner has caught up - admitting it as a voting member"
                    );
                    let index = self.append_config_entry(Command::AddNode { id, addr });
                    self.pending_admin = Some(PendingAdmin {
                        respond_to,
                        stage: AdminStage::Committing {
                            index,
                            removes_self: false,
                        },
                    });
                    self.broadcast_append_entries();
                    self.advance_leader_commit();
                } else {
                    self.pending_admin = Some(PendingAdmin {
                        respond_to,
                        stage: AdminStage::CatchingUp {
                            id,
                            addr,
                            deadline,
                            progress,
                        },
                    });
                }
            }
            AdminStage::Committing {
                index,
                removes_self,
            } => {
                if self.volatile.last_applied >= index {
                    let members = self.membership.ids().collect();
                    let _ = respond_to.send(AdminResult::Applied { members });
                    if removes_self {
                        // The change that took this node out of the cluster is now
                        // committed. It led the cluster through its own removal; now it
                        // hands over. It is not a member, so it will not campaign again.
                        info!("this node's removal is committed - stepping down");
                        self.lose_leadership();
                    }
                } else {
                    self.pending_admin = Some(PendingAdmin {
                        respond_to,
                        stage: AdminStage::Committing {
                            index,
                            removes_self,
                        },
                    });
                }
            }
        }
    }

    /// How much a learner has so far. With much data that takes hours, so what ends an attempt is
    /// not the time it takes, but time without any progress.
    fn learner_progress(&self, id: NodeId) -> LearnerProgress {
        LearnerProgress {
            matched: self.leader_state.match_index.get(&id).copied().unwrap_or(0),
            snapshot: self.snapshot_sends.get(&id).map_or((0, 0), |sender| {
                (sender.last_included_index(), sender.offset())
            }),
        }
    }

    /// Whether a learner that answers is waiting for something that shows no progress but takes
    /// longer the more data there is: this node writing the snapshot for it, or the learner itself
    /// checking and installing one it has received.
    fn learner_is_busy(&self, id: NodeId) -> bool {
        let answers = self.leader_state.last_ack.contains_key(&id) && !self.is_silent(id);
        let installing = |sender: &SnapshotSender| sender.offset() == sender.total_len();
        answers
            && (self.needs_snapshot(id) && self.loading_snapshot
                || self.snapshot_sends.get(&id).is_some_and(installing))
    }

    /// Appends a configuration entry to this leader's log, makes it durable, and
    /// puts it into effect. Returns its index.
    pub(super) fn append_config_entry(&mut self, command: Command) -> u64 {
        let change = command
            .config_change()
            .expect("only membership commands come through here");
        let encoded = command.encode().expect("membership commands always encode");
        let index = self.log.append(self.persistent.current_term, encoded);
        self.append_to_wal(index);
        self.history.record(index, change);
        self.refresh_membership();
        index
    }

    /// Keeps the configuration in step with what just happened to the log: entries
    /// that were truncated away stop counting, entries that were appended start.
    pub(super) fn track_config_entries(
        &mut self,
        truncated_from: Option<u64>,
        appended: &[LogEntry],
    ) {
        let mut changed = false;
        if let Some(from_index) = truncated_from {
            let before = self.history.len();
            self.history.truncate_from(from_index);
            changed |= self.history.len() != before;
        }
        for entry in appended {
            if let Some(change) = config_change_of(&entry.command) {
                self.history.record(entry.index, change);
                changed = true;
            }
        }
        if changed {
            self.refresh_membership();
        }
    }

    /// Recomputes who votes, and makes sure there is a connection to every member.
    pub(super) fn refresh_membership(&mut self) {
        self.membership = self.history.current();
        let membership = &self.membership;
        // A learner that has just become a member is a learner no more.
        self.learners.retain(|id, _| !membership.contains(*id));
        self.connect_missing_peers();
    }

    /// Opens a connection to every member this node is not yet connected to. The
    /// address comes from the configuration entry that added the member.
    pub(super) fn connect_missing_peers(&mut self) {
        let missing: Vec<(NodeId, String)> = self
            .membership
            .iter()
            .filter(|(id, _)| *id != self.config.id && !self.peer_outboxes.contains_key(id))
            .map(|(id, addr)| (id, addr.to_string()))
            .collect();
        for (id, addr) in missing {
            if addr.trim().is_empty() {
                warn!(id, "member has no known address - cannot connect to it");
                continue;
            }
            info!(id, %addr, "connecting to a new member");
            let outbox = (self.connector)(id, &addr);
            self.peer_outboxes.insert(id, outbox);
            // Only meaningful on a leader, harmless elsewhere (reset on election).
            self.leader_state
                .next_index
                .entry(id)
                .or_insert(self.log.last_index() + 1);
            self.leader_state.match_index.entry(id).or_insert(0);
        }
    }

    /// At startup: stop talking to peers the log says are no longer in the cluster.
    pub(super) fn drop_peers_outside_membership(&mut self) {
        let membership = &self.membership;
        let learners = &self.learners;
        self.peer_outboxes
            .retain(|id, _| membership.contains(*id) || learners.contains_key(id));
    }

    /// A removal has committed. Stop sending to the node (it is not a member, and
    /// the leader must not keep its bookkeeping for it forever), unless it has been
    /// added back since.
    pub(super) fn forget_removed_peer(&mut self, id: NodeId) {
        if self.membership.contains(id) || self.learners.contains_key(&id) {
            return;
        }
        self.peer_outboxes.remove(&id);
        self.snapshot_sends.remove(&id);
        self.outrun_total.remove(&id);
        self.remote_reads.remove(&id);
        self.leader_state.next_index.remove(&id);
        self.leader_state.match_index.remove(&id);
        self.leader_state.flow.remove(&id);
        self.leader_state.last_ack.remove(&id);
        self.leader_state.ack_seq.remove(&id);
    }

    pub(super) fn drop_learner(&mut self, id: NodeId) {
        if self.learners.remove(&id).is_some() && !self.membership.contains(id) {
            self.peer_outboxes.remove(&id);
            self.snapshot_sends.remove(&id);
            self.outrun_total.remove(&id);
            self.remote_reads.remove(&id);
            self.leader_state.next_index.remove(&id);
            self.leader_state.match_index.remove(&id);
            self.leader_state.flow.remove(&id);
            self.leader_state.last_ack.remove(&id);
            self.leader_state.ack_seq.remove(&id);
        }
    }

    pub(super) fn drop_learners(&mut self) {
        let ids: Vec<NodeId> = self.learners.keys().copied().collect();
        for id in ids {
            self.drop_learner(id);
        }
    }
}
