//! Handing leadership over before stopping (Raft dissertation §3.10).

use super::*;
use raft_core::TimeoutNowRequest;

/// A 3-node cluster with node 1 leading term 1; node 2 holds the no-op, node 3 holds nothing.
fn leader_with_outputs(dir: &TestDir) -> (Cluster, Outputs) {
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // no-op at index 1, heartbeat round 1
    cluster.handle_rpc(2, append_ack(1, 1, true, 1));
    cluster.apply_committed_entries();
    drain(&mut outputs, 2);
    drain(&mut outputs, 3);
    (cluster, outputs)
}

fn timeout_now_sent(outputs: &mut Outputs, peer: NodeId) -> Option<TimeoutNowRequest> {
    drain(outputs, peer).into_iter().find_map(|msg| match msg {
        RpcMessage::TimeoutNow(req) => Some(req),
        _ => None,
    })
}

fn timeout_now(term: Term, leader_id: NodeId) -> RpcMessage {
    RpcMessage::TimeoutNow(TimeoutNowRequest { term, leader_id })
}

#[test]
fn a_leader_hands_over_to_the_follower_that_holds_the_whole_log() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_outputs(&dir);

    assert!(cluster.begin_handover());

    assert_eq!(cluster.handover.as_ref().map(|h| h.target), Some(2));
    let req = timeout_now_sent(&mut outputs, 2).expect("node 2 should be told to campaign");
    assert_eq!((req.term, req.leader_id), (1, 1));
    assert!(timeout_now_sent(&mut outputs, 3).is_none());
}

#[test]
fn a_handing_over_leader_takes_no_writes_and_sends_them_to_the_follower_taking_over() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_outputs(&dir);
    assert!(cluster.begin_handover());
    let last = cluster.log.last_index();

    let (command, mut receiver) = put_command_with_receiver("a", "1");
    cluster.handle_client_command(command);

    assert!(matches!(
        receiver.try_recv(),
        Ok(ClientCommandResult::NotLeader {
            leader_hint: Some(2)
        })
    ));
    assert_eq!(cluster.log.last_index(), last, "nothing may be logged");
}

#[test]
fn the_follower_is_told_only_once_it_holds_the_whole_log_and_waiting_writes_are_answered() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_outputs(&dir);
    // A write at index 2 that no follower holds yet.
    let (command, mut receiver) = put_command_with_receiver("a", "1");
    cluster.handle_client_command(command);
    drain(&mut outputs, 2);

    assert!(cluster.begin_handover());
    assert!(
        timeout_now_sent(&mut outputs, 2).is_none(),
        "node 2 is missing index 2"
    );

    // Node 2 stores it: committed, but not applied, so the write is still waiting.
    cluster.handle_rpc(2, append_ack(1, 2, true, 2));
    assert!(!cluster.drive_handover());
    assert!(timeout_now_sent(&mut outputs, 2).is_none());

    cluster.apply_committed_entries();
    assert!(matches!(
        receiver.try_recv(),
        Ok(ClientCommandResult::Applied(_))
    ));
    assert!(!cluster.drive_handover());
    assert!(timeout_now_sent(&mut outputs, 2).is_some());
    // Told once, not on every step.
    assert!(!cluster.drive_handover());
    assert!(timeout_now_sent(&mut outputs, 2).is_none());
}

#[test]
fn the_handover_is_over_once_the_new_leader_is_heard_from() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_outputs(&dir);
    assert!(cluster.begin_handover());

    // Node 2 campaigns in term 2: node 1 steps down, but no leader is known yet.
    cluster.handle_rpc(2, vote_request(2, 2));
    assert_eq!(cluster.volatile.role, Role::Follower);
    assert!(!cluster.drive_handover());

    // Node 2 has won and sends its first append.
    cluster.handle_rpc(2, append_request(2, 2, 1, 1, vec![]));
    assert_eq!(cluster.known_leader, Some(2));
    assert!(cluster.drive_handover());
}

#[test]
fn there_is_nothing_to_hand_over_for_a_follower_or_a_leader_no_one_answers() {
    let dir = TestDir::new();
    let mut follower = build_cluster(&dir, &[2, 3]);
    assert!(!follower.begin_handover());
    assert!(follower.handover.is_none());

    let dir = TestDir::new();
    let (mut leader, _outputs) = leader_with_outputs(&dir);
    age_all_acks(&mut leader);
    assert!(!leader.begin_handover());
    assert!(leader.handover.is_none());
}

#[test]
fn told_by_its_leader_a_follower_campaigns_at_once_without_a_pre_vote() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![]));
    assert_eq!(cluster.known_leader, Some(2));
    drain(&mut outputs, 2);

    cluster.handle_rpc(2, timeout_now(1, 2));

    assert_eq!(cluster.volatile.role, Role::Candidate);
    assert_eq!(cluster.persistent.current_term, 2);
    assert_eq!(cluster.persistent.voted_for, Some(1));
    for peer in [2, 3] {
        let sent = drain(&mut outputs, peer);
        assert!(
            sent.iter()
                .any(|m| matches!(m, RpcMessage::RequestVote(r) if r.term == 2)),
            "{peer}: {sent:?}"
        );
        assert!(!sent.iter().any(|m| matches!(m, RpcMessage::PreVote(_))));
    }
}

#[test]
fn only_the_leader_this_node_follows_can_make_it_campaign() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.handle_rpc(2, append_request(3, 2, 0, 0, vec![]));

    // Node 3 does not lead term 3, term 2 is over, and term 4 is no leader this node follows.
    for term in [3, 2, 4] {
        cluster.handle_rpc(3, timeout_now(term, 3));
    }
    cluster.handle_rpc(2, timeout_now(2, 2));
    cluster.handle_rpc(2, timeout_now(4, 2));
    assert_eq!(cluster.volatile.role, Role::Follower);
    assert_eq!(cluster.persistent.current_term, 3);

    cluster.handle_rpc(2, timeout_now(3, 2));
    assert_eq!(cluster.volatile.role, Role::Candidate);
    assert_eq!(cluster.persistent.current_term, 4);
}

#[test]
fn a_node_that_is_not_a_voting_member_never_campaigns_when_told() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![]));
    cluster.membership = Membership::of_ids([2, 3]);
    cluster.handle_rpc(2, timeout_now(1, 2));
    assert_eq!(cluster.volatile.role, Role::Follower);
}

#[test]
fn a_follower_behind_the_log_is_not_told_even_with_no_write_waiting() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // the no-op at index 1, which neither follower holds yet
    assert!(cluster.pending_commands.is_empty());

    assert!(cluster.begin_handover());
    assert!(timeout_now_sent(&mut outputs, 2).is_none());

    cluster.handle_rpc(2, append_ack(1, 1, true, 1));
    assert!(!cluster.drive_handover());
    assert!(timeout_now_sent(&mut outputs, 2).is_some());
}

#[test]
fn a_leader_ignores_being_told_to_campaign() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_outputs(&dir);
    cluster.handle_rpc(2, timeout_now(1, 2));
    assert_eq!(cluster.volatile.role, Role::Leader);
    assert_eq!(cluster.persistent.current_term, 1);
}

#[test]
fn a_timeout_now_in_another_nodes_name_is_dropped() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![]));
    cluster.handle_rpc(3, timeout_now(1, 2));
    assert_eq!(cluster.volatile.role, Role::Follower);
}

#[test]
fn requests_still_queued_when_the_node_stops_are_told_it_is_not_the_leader() {
    let dir = TestDir::new();
    let (mut cluster, handle, _outputs) = make_cluster_with_handle(
        dir.path(),
        &[2, 3],
        ReadMode::Linearizable,
        Limits::default(),
        discarding_connector(),
        ElectionTimeoutConfig::default(),
    );
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    let last = cluster.log.last_index();
    let (write, mut write_answer) = put_command_with_receiver("a", "1");
    handle.command_tx.try_send(write).unwrap();
    let (read, mut read_answer) = read_query("a");
    handle.query_tx.try_send(read).unwrap();

    cluster.answer_queued_requests();

    // Never logged, so safe to retry: not the "unknown" a closed reply channel would mean.
    assert!(matches!(
        write_answer.try_recv(),
        Ok(ClientCommandResult::NotLeader { leader_hint: None })
    ));
    assert!(matches!(
        read_answer.try_recv(),
        Ok(QueryResult::NotLeader { leader_hint: None })
    ));
    assert_eq!(cluster.log.last_index(), last);
    // Nothing more can be queued.
    assert!(handle.command_tx.try_send(put_command("b", "1")).is_err());
}
