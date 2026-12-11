//! Elections: pre-vote, RequestVote, becoming leader, check-quorum and stepping down. Every
//! change of term or vote is made durable here before it is acted on.

use super::*;

impl Cluster {
    /// Writes `current_term` / `voted_for` to disk if they changed. Called after
    /// every code path that can change them and before anything is sent that
    /// depends on them. A no-op (no fsync) when nothing changed, so steady-state
    /// heartbeats cost nothing.
    pub(super) fn persist_hard_state(&mut self) {
        persist_must(
            self.persistence
                .save_hard_state_if_changed(&self.persistent),
            "hard state",
        );
    }

    pub(super) fn reset_election_deadline_if_follower(&mut self) {
        if self.volatile.role != Role::Leader {
            self.election_deadline = Instant::now() + self.election_timeout.random_timeout();
        }
    }

    pub(super) fn step_down(&mut self, new_term: Term) {
        self.persistent.current_term = new_term;
        self.persistent.voted_for = None;
        self.persist_hard_state();
        self.volatile.role = Role::Follower;
        self.vote_tally = None;
        self.pre_vote = None;
        self.election_deadline = Instant::now() + self.election_timeout.random_timeout();
    }

    /// True if this node has reason to believe a working leader exists: it IS the
    /// leader, or it heard from one within the minimum election timeout. Used to
    /// refuse pre-votes, so a node returning from a partition cannot force an
    /// election against a leader that never stopped.
    pub(super) fn leader_is_active(&self) -> bool {
        self.volatile.role == Role::Leader
            || raft_core::clock::now().saturating_duration_since(self.volatile.last_heartbeat)
                < self.election_timeout.min
    }

    /// The election timer fired. Instead of immediately bumping the term and
    /// asking for real votes, first ask whether a majority WOULD vote for us. Only
    /// if they would does a real election start. A node that cannot reach anyone
    /// therefore never changes its term (or writes to disk) no matter how long it
    /// stays cut off.
    pub(super) fn begin_pre_vote(&mut self) {
        // A node that is not a voting member never campaigns: a node waiting to be
        // admitted would otherwise elect itself leader of a cluster of one, and a
        // removed node would keep pestering the cluster it has left. It just keeps
        // waiting, in case the log later says it is a member after all.
        if !self.membership.contains(self.config.id) {
            self.election_deadline = Instant::now() + self.election_timeout.random_timeout();
            return;
        }

        // With no one else to ask, a one-member cluster just elects itself.
        if self.membership.len() == 1 {
            self.begin_election();
            return;
        }

        let proposed_term = self.persistent.current_term + 1;
        self.pre_vote = Some(PreVoteRound {
            term: proposed_term,
            tally: VoteTally::new(self.config.id, &self.membership),
        });
        // If this round gets no majority, the timer fires again and we ask again.
        self.election_deadline = Instant::now() + self.election_timeout.random_timeout();
        info!(
            proposed_term,
            "election timeout - asking peers whether they would vote"
        );

        let req = PreVoteRequest {
            term: proposed_term,
            candidate_id: self.config.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        let peer_ids: Vec<NodeId> = self
            .membership
            .ids()
            .filter(|&id| id != self.config.id)
            .collect();
        for peer_id in peer_ids {
            self.send_to(peer_id, RpcMessage::PreVote(req.clone()));
        }
    }

    /// Check-quorum: a leader that no majority has answered within an election
    /// timeout cannot commit anything and may already have been replaced, so it
    /// steps down instead of accepting writes it can never finish. The wait is the
    /// MAXIMUM election timeout, so a leader never steps down earlier than the
    /// followers could have given up on it.
    pub(super) fn check_quorum(&mut self) {
        if self.membership.len() == 1 && self.membership.contains(self.config.id) {
            return;
        }
        let has_quorum = self.leader_state.has_recent_quorum(
            self.config.id,
            &self.membership,
            raft_core::clock::now(),
            self.election_timeout.max,
        );
        if !has_quorum {
            warn!(
                term = self.persistent.current_term,
                "no majority has answered this leader within an election timeout - stepping down"
            );
            self.lose_leadership();
        }
    }

    /// Gives up leadership without any change of term (the term is only ever
    /// changed by hearing about a newer one), and answers every write that was
    /// waiting on this node.
    pub(super) fn lose_leadership(&mut self) {
        self.volatile.role = Role::Follower;
        self.vote_tally = None;
        self.pre_vote = None;
        self.known_leader = None;
        self.election_deadline = Instant::now() + self.election_timeout.random_timeout();
        self.abort_pending_requests();
    }

    pub(super) fn begin_election(&mut self) {
        self.elections_started += 1;
        self.pre_vote = None;
        let req = start_election(
            &mut self.persistent,
            &mut self.volatile,
            &self.log,
            self.config.id,
        );
        // The new term and our vote for ourselves must be durable before any
        // RequestVote leaves this node.
        self.persist_hard_state();
        self.known_leader = None;
        self.vote_tally = Some(VoteTally::new(self.config.id, &self.membership));
        self.election_deadline = Instant::now() + self.election_timeout.random_timeout();
        info!(term = self.persistent.current_term, "starting election");

        let peer_ids: Vec<NodeId> = self
            .membership
            .ids()
            .filter(|&id| id != self.config.id)
            .collect();
        for peer_id in peer_ids {
            self.send_to(peer_id, RpcMessage::RequestVote(req.clone()));
        }

        if self
            .vote_tally
            .as_ref()
            .map(|t| t.has_majority())
            .unwrap_or(false)
        {
            self.become_leader();
        }
    }

    pub(super) fn become_leader(&mut self) {
        self.leader_elections_won += 1;
        info!(term = self.persistent.current_term, "became leader");
        self.volatile.role = Role::Leader;
        self.known_leader = Some(self.config.id);
        self.vote_tally = None;

        self.pre_vote = None;

        let next = self.log.last_index() + 1;
        self.leader_state = LeaderState::default();
        let elected_at = raft_core::clock::now();
        for &peer_id in self.peer_outboxes.keys() {
            self.leader_state.next_index.insert(peer_id, next);
            self.leader_state.match_index.insert(peer_id, 0);
            // A majority just voted for us, so every peer starts with a fresh
            // acknowledgement; check-quorum only fires if that goes stale.
            self.leader_state.record_ack(peer_id, elected_at);
        }

        // Raft paper section 8: immediately append a no-op entry in this
        // leader's OWN current term. Entries the previous leader replicated
        // to a majority but never got to mark committed (e.g. it crashed
        // before sending the next heartbeat) sit safely in the log but
        // can't be committed directly by this leader - advance_commit_index
        // only ever commits current-term entries directly. Once this no-op
        // commits, the log-matching property means everything before it
        // (including those stranded entries) becomes committed too.
        let noop = Command::NoOp.encode().expect("NoOp always encodes");
        let noop_index = self.log.append(self.persistent.current_term, noop);
        self.noop_index = noop_index;
        self.append_to_wal(noop_index);

        self.broadcast_append_entries();

        // Covers the single-node-cluster case (majority of one, satisfied
        // immediately) where no AppendEntriesResponse will ever arrive to
        // trigger this otherwise.
        self.advance_leader_commit();
    }
}
