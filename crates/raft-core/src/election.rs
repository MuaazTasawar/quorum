use crate::log::Log;
use crate::membership::Membership;
use crate::messages::{PreVoteRequest, PreVoteResponse, RequestVoteRequest, RequestVoteResponse};
use crate::state::{LeaderState, NodeId, PersistentState, Role, VolatileState};
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// Election timeouts must be randomized within a range so that, when a leader
/// dies, followers don't all become candidates in the same instant and split
/// the vote forever (Raft paper §5.2). 150-300ms is the paper's reference range;
/// exposed as a config so tests can shrink it for fast simulated elections.
#[derive(Debug, Clone, Copy)]
pub struct ElectionTimeoutConfig {
    pub min: Duration,
    pub max: Duration,
    /// How often a leader sends heartbeats, when set; otherwise a quarter of `min`.
    pub heartbeat: Option<Duration>,
}

impl Default for ElectionTimeoutConfig {
    fn default() -> Self {
        Self {
            min: Duration::from_millis(150),
            max: Duration::from_millis(300),
            heartbeat: None,
        }
    }
}

impl ElectionTimeoutConfig {
    /// Timeouts drawn from `min` up to twice `min`: the same 1:2 spread as the paper's
    /// 150-300 ms, so one number is enough to configure it.
    pub fn from_min(min: Duration) -> Self {
        Self {
            min,
            max: min * 2,
            heartbeat: None,
        }
    }

    /// The same timeouts with heartbeats every `interval` instead of a quarter of `min`.
    /// Keep it well below `min`, or followers give up on a healthy leader.
    pub fn with_heartbeat(self, interval: Duration) -> Self {
        Self {
            heartbeat: Some(interval),
            ..self
        }
    }

    /// How often a leader sends heartbeats: as set, or by default a quarter of the shortest
    /// election timeout, so a follower hears from a healthy leader several times before it
    /// could give up on it.
    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat.unwrap_or(self.min / 4)
    }

    pub fn random_timeout(&self) -> Duration {
        let min_ms = self.min.as_millis() as u64;
        let max_ms = self.max.as_millis() as u64;
        let ms = crate::clock::random_between(min_ms, max_ms);
        Duration::from_millis(ms)
    }
}

/// Tracks votes received while this node is a Candidate. Not part of
/// `PersistentState` (doesn't survive restart - a restarted node just starts a
/// fresh election) and not part of `LeaderState` (only relevant pre-leadership).
///
/// Only votes from the voting members count, and the candidate's own vote counts
/// only if it is itself a member. The membership is copied in when the tally is
/// created: a candidate cannot receive a configuration change mid-election,
/// because accepting an append would end its candidacy.
#[derive(Debug, Default)]
pub struct VoteTally {
    votes_received: HashSet<NodeId>,
    members: Membership,
}

impl VoteTally {
    pub fn new(self_id: NodeId, membership: &Membership) -> Self {
        let mut votes_received = HashSet::new();
        votes_received.insert(self_id); // a candidate always votes for itself
        Self {
            votes_received,
            members: membership.clone(),
        }
    }

    pub fn record_vote(&mut self, voter: NodeId) {
        self.votes_received.insert(voter);
    }

    /// A candidate becomes leader once it has votes from a strict majority of
    /// the voting members - e.g. 3 out of 5. Votes from anyone who is not a member
    /// (a learner, a removed node) are ignored.
    pub fn has_majority(&self) -> bool {
        self.members.is_quorum(self.votes_received.iter().copied())
    }
}

/// Transitions this node from Follower/Candidate into a new election round:
/// increments the term, votes for itself, and returns the request to broadcast
/// to every peer. Callers (the node crate) are responsible for actually sending
/// it over the network and resetting the election timer.
pub fn start_election(
    persistent: &mut PersistentState,
    volatile: &mut VolatileState,
    log: &Log,
    self_id: NodeId,
) -> RequestVoteRequest {
    persistent.current_term += 1;
    persistent.voted_for = Some(self_id);
    volatile.role = Role::Candidate;
    volatile.last_heartbeat = crate::clock::now();

    RequestVoteRequest {
        term: persistent.current_term,
        candidate_id: self_id,
        last_log_index: log.last_index(),
        last_log_term: log.last_term(),
    }
}

/// Implements the RequestVote RPC receiver logic from the Raft paper (§5.2, §5.4.1).
/// Two conditions must both hold for a vote to be granted:
///   1. The requester's term is >= ours (an old candidate can't win votes), and
///      we haven't already voted for someone else this term.
///   2. The requester's log is at least as up-to-date as ours (compares last
///      log term first, then index) - this is what prevents a node with missing
///      committed entries from ever becoming leader.
pub fn handle_request_vote(
    persistent: &mut PersistentState,
    volatile: &mut VolatileState,
    log: &Log,
    req: &RequestVoteRequest,
) -> RequestVoteResponse {
    // Stale term: reject outright, tell the candidate our (higher) term so it
    // can step down out of its own stale candidacy.
    if req.term < persistent.current_term {
        return RequestVoteResponse {
            term: persistent.current_term,
            vote_granted: false,
        };
    }

    // Newer term: we must update ours and revert to Follower before considering
    // the vote - a Candidate or Leader that sees a higher term is no longer valid.
    if req.term > persistent.current_term {
        persistent.current_term = req.term;
        persistent.voted_for = None;
        volatile.role = Role::Follower;
    }

    let already_voted_for_other = matches!(
        persistent.voted_for,
        Some(voted) if voted != req.candidate_id
    );

    let candidate_log_up_to_date =
        (req.last_log_term, req.last_log_index) >= (log.last_term(), log.last_index());

    if !already_voted_for_other && candidate_log_up_to_date {
        persistent.voted_for = Some(req.candidate_id);
        volatile.last_heartbeat = crate::clock::now(); // granting a vote counts as contact
        RequestVoteResponse {
            term: persistent.current_term,
            vote_granted: true,
        }
    } else {
        RequestVoteResponse {
            term: persistent.current_term,
            vote_granted: false,
        }
    }
}

/// Answers a pre-vote: "would you vote for me if I started an election?"
/// (Raft dissertation §9.6.)
///
/// This is deliberately READ-ONLY. It takes `&PersistentState` and never touches
/// `VolatileState`, so answering cannot change the term, spend the node's vote,
/// change its role, or reset its election timer. That is the whole point: a
/// node that keeps timing out because it is cut off from the cluster can send as
/// many of these as it likes without any effect on anyone, instead of bumping
/// its own term each time and then deposing a healthy leader on reconnect.
///
/// A pre-vote is granted only if ALL of these hold:
///   1. The proposed term is genuinely newer than ours.
///   2. The asker's log is at least as up-to-date as ours (the same rule as a
///      real vote, so a node missing committed entries can never get started).
///   3. We have no reason to think a leader is alive. `leader_active` is true if
///      this node IS the leader, or has heard from one within the minimum
///      election timeout. Without this, a node rejoining after a partition (whose
///      log may be perfectly up to date) would collect pre-votes and force an
///      election against a leader that never stopped working.
pub fn handle_pre_vote(
    persistent: &PersistentState,
    log: &Log,
    req: &PreVoteRequest,
    leader_active: bool,
) -> PreVoteResponse {
    let candidate_log_up_to_date =
        (req.last_log_term, req.last_log_index) >= (log.last_term(), log.last_index());

    let granted = req.term > persistent.current_term && candidate_log_up_to_date && !leader_active;

    PreVoteResponse {
        term: persistent.current_term,
        vote_granted: granted,
        request_term: req.term,
    }
}

/// The follower a leader hands leadership over to (Raft dissertation §3.10): a voting member
/// that answered within `window`, holding the most of the log, the lowest id among equals.
/// `None` when there is no one to hand over to. The leader still waits until the chosen one
/// holds the whole log before it tells it to campaign.
pub fn choose_transfer_target(
    leader: &LeaderState,
    membership: &Membership,
    self_id: NodeId,
    now: Instant,
    window: Duration,
) -> Option<NodeId> {
    membership
        .ids()
        .filter(|&id| id != self_id)
        .filter(|id| {
            leader
                .last_ack
                .get(id)
                .is_some_and(|&at| now.saturating_duration_since(at) <= window)
        })
        .max_by_key(|id| {
            (
                leader.match_index.get(id).copied().unwrap_or(0),
                std::cmp::Reverse(*id),
            )
        })
}

#[cfg(test)]
mod tests {
    #[test]
    fn from_min_spreads_the_timeout_between_min_and_twice_min() {
        let cfg = ElectionTimeoutConfig::from_min(Duration::from_millis(1000));
        assert_eq!(cfg.min, Duration::from_millis(1000));
        assert_eq!(cfg.max, Duration::from_millis(2000));
        for _ in 0..200 {
            let t = cfg.random_timeout();
            assert!(t >= cfg.min && t <= cfg.max, "{t:?}");
        }
    }

    #[test]
    fn a_set_heartbeat_replaces_the_quarter_and_leaves_the_timeouts_alone() {
        let cfg = ElectionTimeoutConfig::from_min(Duration::from_millis(1000))
            .with_heartbeat(Duration::from_millis(100));
        assert_eq!(cfg.heartbeat_interval(), Duration::from_millis(100));
        assert_eq!(cfg.min, Duration::from_millis(1000));
        assert_eq!(cfg.max, Duration::from_millis(2000));
    }

    #[test]
    fn the_heartbeat_is_a_quarter_of_the_shortest_timeout() {
        assert_eq!(
            ElectionTimeoutConfig::from_min(Duration::from_millis(1000)).heartbeat_interval(),
            Duration::from_millis(250)
        );
        // The default keeps its historical 37.5 ms heartbeat.
        assert_eq!(
            ElectionTimeoutConfig::default().heartbeat_interval(),
            Duration::from_micros(37_500)
        );
    }

    use super::*;

    fn fresh_state() -> (PersistentState, VolatileState, Log) {
        (PersistentState::default(), VolatileState::new(), Log::new())
    }

    #[test]
    fn grants_vote_for_higher_term_with_up_to_date_log() {
        let (mut persistent, mut volatile, log) = fresh_state();
        let req = RequestVoteRequest {
            term: 1,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        };
        let resp = handle_request_vote(&mut persistent, &mut volatile, &log, &req);
        assert!(resp.vote_granted);
        assert_eq!(persistent.voted_for, Some(2));
    }

    #[test]
    fn rejects_vote_for_stale_term() {
        let (mut persistent, mut volatile, log) = fresh_state();
        persistent.current_term = 5;
        let req = RequestVoteRequest {
            term: 3,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        };
        let resp = handle_request_vote(&mut persistent, &mut volatile, &log, &req);
        assert!(!resp.vote_granted);
        assert_eq!(resp.term, 5);
    }

    #[test]
    fn rejects_second_vote_in_same_term() {
        let (mut persistent, mut volatile, log) = fresh_state();
        let req1 = RequestVoteRequest {
            term: 1,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        };
        let req2 = RequestVoteRequest {
            term: 1,
            candidate_id: 3,
            last_log_index: 0,
            last_log_term: 0,
        };

        let resp1 = handle_request_vote(&mut persistent, &mut volatile, &log, &req1);
        let resp2 = handle_request_vote(&mut persistent, &mut volatile, &log, &req2);

        assert!(resp1.vote_granted);
        assert!(!resp2.vote_granted);
    }

    #[test]
    fn rejects_vote_when_candidate_log_is_behind() {
        let (mut persistent, mut volatile, mut log) = fresh_state();
        log.append(1, b"existing entry".to_vec()); // our log has 1 entry at term 1

        let req = RequestVoteRequest {
            term: 2,
            candidate_id: 2,
            last_log_index: 0, // candidate's log is empty - behind ours
            last_log_term: 0,
        };
        let resp = handle_request_vote(&mut persistent, &mut volatile, &log, &req);
        assert!(!resp.vote_granted);
    }

    #[test]
    fn vote_tally_reaches_majority_at_correct_threshold() {
        let mut tally = VoteTally::new(1, &Membership::of_ids(1..=5)); // 5-node cluster, self_id = 1
        assert!(!tally.has_majority()); // 1/5 votes
        tally.record_vote(2);
        assert!(!tally.has_majority()); // 2/5 votes
        tally.record_vote(3);
        assert!(tally.has_majority()); // 3/5 votes - majority reached
    }

    #[test]
    fn votes_from_non_members_do_not_count() {
        // Members {1,2,3}; 8 and 9 are learners or strangers.
        let mut tally = VoteTally::new(1, &Membership::of_ids([1, 2, 3]));
        tally.record_vote(8);
        tally.record_vote(9);
        assert!(
            !tally.has_majority(),
            "1 member vote out of 3 plus two outsiders"
        );
        tally.record_vote(2);
        assert!(tally.has_majority());
    }

    #[test]
    fn a_candidate_that_is_not_a_member_does_not_count_its_own_vote() {
        // Members {2,3,4}; the candidate (1) is not one of them.
        let mut tally = VoteTally::new(1, &Membership::of_ids([2, 3, 4]));
        tally.record_vote(2);
        assert!(!tally.has_majority(), "one member vote of three");
        tally.record_vote(3);
        assert!(tally.has_majority());
    }

    #[test]
    fn a_single_member_candidate_wins_on_its_own_vote() {
        assert!(VoteTally::new(1, &Membership::of_ids([1])).has_majority());
    }

    // ---- pre-vote -----------------------------------------------------------

    fn pre_vote(
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    ) -> PreVoteRequest {
        PreVoteRequest {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        }
    }

    #[test]
    fn pre_vote_is_granted_for_a_newer_term_with_an_up_to_date_log_and_no_active_leader() {
        let (mut persistent, _, log) = fresh_state();
        persistent.current_term = 3;
        let resp = handle_pre_vote(&persistent, &log, &pre_vote(4, 2, 0, 0), false);
        assert!(resp.vote_granted);
        assert_eq!(resp.term, 3);
    }

    #[test]
    fn pre_vote_is_denied_while_a_leader_is_active() {
        let (persistent, _, log) = fresh_state();
        let resp = handle_pre_vote(&persistent, &log, &pre_vote(1, 2, 0, 0), true);
        assert!(
            !resp.vote_granted,
            "a healthy leader must not be disrupted by a rejoining node"
        );
    }

    #[test]
    fn pre_vote_is_denied_when_the_askers_log_is_behind() {
        let (persistent, _, mut log) = fresh_state();
        log.append(1, b"entry".to_vec());
        let resp = handle_pre_vote(&persistent, &log, &pre_vote(2, 2, 0, 0), false);
        assert!(!resp.vote_granted);
    }

    #[test]
    fn pre_vote_is_denied_for_a_term_that_is_not_newer() {
        let (mut persistent, _, log) = fresh_state();
        persistent.current_term = 5;
        assert!(!handle_pre_vote(&persistent, &log, &pre_vote(5, 2, 0, 0), false).vote_granted);
        assert!(!handle_pre_vote(&persistent, &log, &pre_vote(4, 2, 0, 0), false).vote_granted);
    }

    #[test]
    fn a_denial_reports_the_responders_higher_term() {
        let (mut persistent, _, log) = fresh_state();
        persistent.current_term = 9;
        let resp = handle_pre_vote(&persistent, &log, &pre_vote(2, 2, 0, 0), false);
        assert!(!resp.vote_granted);
        assert_eq!(resp.term, 9, "the asker learns it is out of date");
    }

    #[test]
    fn the_response_echoes_the_requested_term() {
        let (persistent, _, log) = fresh_state();
        let resp = handle_pre_vote(&persistent, &log, &pre_vote(7, 2, 0, 0), false);
        assert_eq!(resp.request_term, 7);
    }

    #[test]
    fn granting_a_pre_vote_does_not_use_up_the_voters_real_vote() {
        let (mut persistent, mut volatile, log) = fresh_state();

        // Promise node 2 a pre-vote for term 1...
        let pre = handle_pre_vote(&persistent, &log, &pre_vote(1, 2, 0, 0), false);
        assert!(pre.vote_granted);
        assert_eq!(
            persistent.voted_for, None,
            "a pre-vote must not record a vote"
        );
        assert_eq!(
            persistent.current_term, 0,
            "a pre-vote must not change the term"
        );

        // ...the real vote for term 1 is still free, and can go to a different node.
        let real = RequestVoteRequest {
            term: 1,
            candidate_id: 3,
            last_log_index: 0,
            last_log_term: 0,
        };
        assert!(handle_request_vote(&mut persistent, &mut volatile, &log, &real).vote_granted);
    }
    #[test]
    fn the_handover_goes_to_the_live_member_with_the_most_of_the_log() {
        let membership = Membership::of_ids([1, 2, 3, 4, 5]);
        let now = crate::clock::now();
        let window = Duration::from_secs(2);
        let mut leader = LeaderState::default();
        for (id, matched) in [(2, 40), (3, 90), (4, 90), (5, 95)] {
            leader.match_index.insert(id, matched);
            leader.record_ack(id, now);
        }
        // Node 5 has the most, but it has not answered for a while.
        leader.record_ack(5, now - Duration::from_secs(3));
        // Node 6 has everything, but it is a learner.
        leader.match_index.insert(6, 100);
        leader.record_ack(6, now);
        let chosen = choose_transfer_target(&leader, &membership, 1, now, window);
        assert_eq!(chosen, Some(3), "3 and 4 hold the same: the lower id");

        leader.record_ack(5, now);
        assert_eq!(
            choose_transfer_target(&leader, &membership, 1, now, window),
            Some(5)
        );
    }

    #[test]
    fn there_is_no_one_to_hand_over_to_alone_or_with_only_silent_members() {
        let now = crate::clock::now();
        let window = Duration::from_secs(2);
        let leader = LeaderState::default();
        let alone = Membership::of_ids([1]);
        assert_eq!(
            choose_transfer_target(&leader, &alone, 1, now, window),
            None
        );
        // Members that never answered this leader.
        let three = Membership::of_ids([1, 2, 3]);
        assert_eq!(
            choose_transfer_target(&leader, &three, 1, now, window),
            None
        );
        // The leader itself is never chosen, whatever it holds.
        let mut leader = LeaderState::default();
        leader.match_index.insert(1, 100);
        leader.record_ack(1, now);
        assert_eq!(
            choose_transfer_target(&leader, &three, 1, now, window),
            None
        );
    }
}
