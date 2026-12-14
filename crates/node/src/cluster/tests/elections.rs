//! Pre-vote and check-quorum.

use super::*;

// ---- pre-vote -----------------------------------------------------------

#[test]
fn the_configured_election_timeout_is_the_one_the_cluster_runs_on() {
    let dir = TestDir::new();
    let timing = ElectionTimeoutConfig::from_min(Duration::from_millis(1200));
    let before = Instant::now();
    let (cluster, _outputs) = make_cluster_timed(
        dir.path(),
        &[2, 3],
        ReadMode::Linearizable,
        Limits::default(),
        discarding_connector(),
        timing,
    );
    assert_eq!(cluster.election_timeout.min, Duration::from_millis(1200));
    assert_eq!(cluster.election_timeout.max, Duration::from_millis(2400));
    // The first deadline is drawn from the configured range, not the 150-300 ms default.
    let wait = cluster.election_deadline.duration_since(before);
    assert!(wait >= Duration::from_millis(1200), "{wait:?}");
    assert!(wait <= Duration::from_millis(2500), "{wait:?}");
    // And the leader's heartbeat follows it.
    assert_eq!(cluster.heartbeat_interval(), Duration::from_millis(300));
}

#[test]
fn the_default_cluster_still_uses_the_fast_range_the_tests_rely_on() {
    let dir = TestDir::new();
    let cluster = build_cluster(&dir, &[2, 3]);
    assert_eq!(cluster.election_timeout.min, Duration::from_millis(150));
    assert_eq!(cluster.election_timeout.max, Duration::from_millis(300));
}

#[test]
fn an_election_timeout_starts_a_pre_vote_and_changes_no_state() {
    let dir = TestDir::new();
    {
        let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
        cluster.begin_pre_vote();

        assert_eq!(cluster.persistent.current_term, 0, "term must not move");
        assert_eq!(cluster.persistent.voted_for, None, "no vote may be cast");
        assert_eq!(cluster.volatile.role, Role::Follower);

        for peer in [2, 3] {
            let sent = drain(&mut outputs, peer);
            assert_eq!(sent.len(), 1);
            assert!(
                matches!(&sent[0], RpcMessage::PreVote(req) if req.term == 1 && req.candidate_id == 1),
                "peer {peer} should be asked about term 1, got {sent:?}"
            );
        }
    }
    // And nothing was written to disk either: a node that is cut off and
    // timing out over and over costs no fsyncs.
    let cluster = build_cluster(&dir, &[2, 3]);
    assert_eq!(cluster.persistent.current_term, 0);
}

#[test]
fn a_pre_vote_majority_starts_the_real_election() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.begin_pre_vote();
    drain(&mut outputs, 2);
    drain(&mut outputs, 3);

    // One peer's yes plus our own makes 2 of 3.
    cluster.handle_rpc(2, pre_vote_response(0, true, 1));

    assert_eq!(cluster.persistent.current_term, 1);
    assert_eq!(cluster.persistent.voted_for, Some(1));
    assert_eq!(cluster.volatile.role, Role::Candidate);
    let sent = drain(&mut outputs, 3);
    assert!(
        sent.iter()
            .any(|m| matches!(m, RpcMessage::RequestVote(req) if req.term == 1)),
        "real vote requests must follow, got {sent:?}"
    );
}

#[test]
fn denied_pre_votes_never_start_an_election() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.begin_pre_vote();

    cluster.handle_rpc(2, pre_vote_response(0, false, 1));
    cluster.handle_rpc(3, pre_vote_response(0, false, 1));

    assert_eq!(cluster.persistent.current_term, 0);
    assert_eq!(cluster.volatile.role, Role::Follower);
}

#[test]
fn a_late_answer_to_an_earlier_pre_vote_round_is_ignored() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.begin_pre_vote(); // proposes term 1

    cluster.handle_rpc(2, pre_vote_response(0, true, 99));

    assert_eq!(cluster.persistent.current_term, 0);
    assert_eq!(cluster.volatile.role, Role::Follower);
}

#[test]
fn a_pre_vote_denial_from_a_newer_term_makes_the_asker_step_down_to_it() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.begin_pre_vote();

    cluster.handle_rpc(2, pre_vote_response(8, false, 1));

    assert_eq!(
        cluster.persistent.current_term, 8,
        "learns it was out of date"
    );
    assert!(cluster.pre_vote.is_none());
}

#[test]
fn hearing_from_a_leader_cancels_a_pre_vote_in_progress() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.begin_pre_vote();
    assert!(cluster.pre_vote.is_some());

    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![]));

    assert!(cluster.pre_vote.is_none());
}

#[test]
fn a_vote_request_in_another_nodes_name_is_dropped() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    forget_leader_contact(&mut cluster);

    // Node 3 asks for a vote for node 2.
    cluster.handle_rpc(3, vote_request(5, 2));
    cluster.handle_rpc(3, pre_vote_request(5, 2));

    assert_eq!(cluster.persistent.voted_for, None, "no vote spent");
    assert_eq!(cluster.persistent.current_term, 0, "term untouched");
    assert!(drain(&mut outputs, 2).is_empty());
    assert!(drain(&mut outputs, 3).is_empty(), "no answer at all");

    // The same request from node 2 itself is answered as usual.
    cluster.handle_rpc(2, vote_request(5, 2));
    assert_eq!(cluster.persistent.voted_for, Some(2));
}

#[test]
fn entries_in_another_nodes_name_are_dropped() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);

    // Node 3 sends entries claiming node 2 is the leader.
    cluster.handle_rpc(3, append_request(4, 2, 0, 0, vec![entry(4, 1, "forged")]));

    assert_eq!(cluster.log.last_index(), 0, "nothing appended");
    assert_eq!(cluster.persistent.current_term, 0);
    assert_eq!(cluster.known_leader, None);
    assert!(drain(&mut outputs, 3).is_empty());
}

#[test]
fn answering_a_pre_vote_has_no_side_effects_on_the_voter() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 3;
    forget_leader_contact(&mut cluster);
    let deadline_before = cluster.election_deadline;

    cluster.handle_rpc(2, pre_vote_request(4, 2));

    let sent = drain(&mut outputs, 2);
    assert!(
        matches!(&sent[..], [RpcMessage::PreVoteResponse(r)] if r.vote_granted && r.term == 3 && r.request_term == 4),
        "expected a single grant, got {sent:?}"
    );
    assert_eq!(cluster.persistent.current_term, 3, "term must not change");
    assert_eq!(cluster.persistent.voted_for, None, "vote must not be spent");
    assert_eq!(cluster.volatile.role, Role::Follower);
    assert_eq!(
        cluster.election_deadline, deadline_before,
        "timer must not be reset"
    );
}

#[test]
fn a_follower_that_recently_heard_from_a_leader_denies_pre_votes() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    // A real leader (node 2) is heard from right now.
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![]));
    drain(&mut outputs, 2);

    cluster.handle_rpc(3, pre_vote_request(2, 3));

    let sent = drain(&mut outputs, 3);
    assert!(
        matches!(&sent[..], [RpcMessage::PreVoteResponse(r)] if !r.vote_granted),
        "a node with a live leader must refuse, got {sent:?}"
    );
}

#[test]
fn a_leader_denies_pre_votes() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    drain(&mut outputs, 2);

    cluster.handle_rpc(2, pre_vote_request(2, 2));

    let sent = drain(&mut outputs, 2);
    assert!(
        matches!(&sent[..], [RpcMessage::PreVoteResponse(r)] if !r.vote_granted),
        "a working leader must refuse, got {sent:?}"
    );
    assert_eq!(cluster.volatile.role, Role::Leader);
}

#[test]
fn a_single_node_cluster_skips_the_pre_vote() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    cluster.begin_pre_vote();
    assert_eq!(cluster.volatile.role, Role::Leader);
}

// ---- check-quorum -------------------------------------------------------

#[test]
fn a_leader_no_majority_has_answered_steps_down_and_fails_its_waiting_writes() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    let (command, mut receiver) = put_command_with_receiver("a", "1");
    cluster.handle_client_command(command);

    age_all_acks(&mut cluster);
    cluster.check_quorum();

    assert_eq!(cluster.volatile.role, Role::Follower);
    assert_eq!(
        cluster.persistent.current_term, 1,
        "stepping down must not touch the term"
    );
    assert!(matches!(
        receiver.try_recv(),
        Ok(ClientCommandResult::LeadershipLost)
    ));
    assert_eq!(cluster.known_leader, None);
}

#[test]
fn a_leader_that_a_majority_answered_recently_keeps_its_leadership() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    age_all_acks(&mut cluster);

    // Node 2 answers now: the leader plus node 2 is 2 of 3.
    cluster.handle_rpc(
        2,
        RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
            term: 1,
            success: true,
            conflict_index: None,
            match_index: 1,
            seq: 0,
        }),
    );
    cluster.check_quorum();

    assert_eq!(cluster.volatile.role, Role::Leader);
}

#[test]
fn a_rejection_still_counts_as_the_follower_being_reachable() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    age_all_acks(&mut cluster);

    cluster.handle_rpc(
        2,
        RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
            term: 1,
            success: false,
            conflict_index: Some(0),
            match_index: 0,
            seq: 0,
        }),
    );
    cluster.check_quorum();

    assert_eq!(cluster.volatile.role, Role::Leader);
}

#[test]
fn a_response_from_an_earlier_term_does_not_count_as_contact() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    age_all_acks(&mut cluster);

    cluster.handle_rpc(
        2,
        RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
            term: 1,
            success: true,
            conflict_index: None,
            match_index: 1,
            seq: 0,
        }),
    );
    cluster.check_quorum();

    assert_eq!(
        cluster.volatile.role,
        Role::Follower,
        "a stale response proves nothing"
    );
}

#[test]
fn a_single_node_leader_never_steps_down() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    cluster.begin_election();
    cluster.check_quorum();
    assert_eq!(cluster.volatile.role, Role::Leader);
}
