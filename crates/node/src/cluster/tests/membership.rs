//! Membership changes and learners.

use super::*;

// ---- membership changes ---------------------------------------------------

use std::sync::{Arc, Mutex};

/// The connections a node opened through its `PeerConnector`, keyed by peer.
type Connections = Arc<Mutex<HashMap<NodeId, mpsc::Receiver<RpcMessage>>>>;

pub(super) fn recording_connector(connections: &Connections) -> PeerConnector {
    let connections = connections.clone();
    Box::new(move |id, _addr| {
        let (tx, rx) = mpsc::channel(1024);
        connections.lock().unwrap().insert(id, rx);
        tx
    })
}

pub(super) fn make_cluster_recording(
    dir: &Path,
    peer_ids: &[NodeId],
) -> (Cluster, Outputs, Connections) {
    let connections = Connections::default();
    let (cluster, outputs) = make_cluster_core(
        dir,
        peer_ids,
        ReadMode::Linearizable,
        Limits::default(),
        recording_connector(&connections),
    );
    (cluster, outputs, connections)
}

/// What this node has sent to `peer` over a connection it opened itself.
pub(super) fn drain_connection(connections: &Connections, peer: NodeId) -> Vec<RpcMessage> {
    let mut guard = connections.lock().unwrap();
    let rx = guard
        .get_mut(&peer)
        .unwrap_or_else(|| panic!("no connection to node {peer}"));
    let mut messages = Vec::new();
    while let Ok(msg) = rx.try_recv() {
        messages.push(msg);
    }
    messages
}

pub(super) fn admin(change: MembershipChange) -> (ClientAdmin, oneshot::Receiver<AdminResult>) {
    let (respond_to, receiver) = oneshot::channel();
    (ClientAdmin { change, respond_to }, receiver)
}

pub(super) fn add(id: NodeId) -> MembershipChange {
    MembershipChange::Add {
        id,
        addr: format!("node{id}:7000"),
    }
}

pub(super) fn remove(id: NodeId) -> MembershipChange {
    MembershipChange::Remove { id }
}

/// What the event loop does after every event.
pub(super) fn after_event(cluster: &mut Cluster) {
    cluster.apply_committed_entries();
    cluster.maybe_snapshot();
    cluster.drive_admin();
}

/// The same, until the snapshot work this starts is done too.
pub(super) fn settle(cluster: &mut Cluster) {
    after_event(cluster);
    while run_job(cluster) {
        after_event(cluster);
    }
}

pub(super) fn members(cluster: &Cluster) -> Vec<NodeId> {
    cluster.membership.ids().collect()
}

pub(super) fn ack(cluster: &mut Cluster, from: NodeId, match_index: u64) {
    let term = cluster.persistent.current_term;
    cluster.handle_rpc(
        from,
        append_ack(term, cluster.heartbeat_seq, true, match_index),
    );
    settle(cluster);
}

pub(super) fn request_change(
    cluster: &mut Cluster,
    change: MembershipChange,
) -> oneshot::Receiver<AdminResult> {
    let (request, receiver) = admin(change);
    cluster.handle_client_admin(request);
    settle(cluster);
    receiver
}

pub(super) fn rejected(mut receiver: oneshot::Receiver<AdminResult>) -> AdminRejection {
    match receiver.try_recv() {
        Ok(AdminResult::Rejected(reason)) => reason,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

pub(super) fn config_entry_commands(cluster: &Cluster) -> Vec<Command> {
    (cluster.log.first_index()..=cluster.log.last_index())
        .filter_map(|i| Command::decode(&cluster.log.get(i).unwrap().command).ok())
        .filter(|c| c.config_change().is_some())
        .collect()
}

#[test]
fn a_follower_refuses_a_membership_change_and_names_the_leader() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.known_leader = Some(2);
    let mut receiver = request_change(&mut cluster, add(4));
    match receiver.try_recv() {
        Ok(AdminResult::NotLeader { leader_hint }) => assert_eq!(leader_hint, Some(2)),
        other => panic!("expected NotLeader, got {other:?}"),
    }
    assert!(cluster.learners.is_empty());
}

#[test]
fn a_new_leader_refuses_changes_until_its_own_noop_has_committed() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // no-op at index 1, not yet committed
    assert_eq!(
        rejected(request_change(&mut cluster, add(4))),
        AdminRejection::NotReady
    );
    assert_eq!(
        rejected(request_change(&mut cluster, remove(3))),
        AdminRejection::NotReady
    );
    assert_eq!(
        cluster.log.last_index(),
        1,
        "a refused change must log nothing"
    );

    ack(&mut cluster, 2, 1); // the no-op commits
    let receiver = request_change(&mut cluster, add(4));
    drop(receiver);
    assert!(cluster.learners.contains_key(&4), "now it is accepted");
}

#[test]
fn a_new_member_starts_as_a_learner_that_is_sent_the_log_but_not_logged() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);

    let mut receiver = request_change(&mut cluster, add(4));

    assert!(cluster.learners.contains_key(&4));
    assert_eq!(members(&cluster), vec![1, 2, 3], "not a voter yet");
    assert_eq!(
        config_entry_commands(&cluster).len(),
        0,
        "nothing logged yet"
    );
    assert!(receiver.try_recv().is_err(), "the caller is still waiting");
    let sent = drain_connection(&connections, 4);
    assert!(
        sent.iter()
            .any(|m| matches!(m, RpcMessage::AppendEntries(_))),
        "the learner is sent the log: {sent:?}"
    );
}

#[test]
fn a_learner_that_has_not_caught_up_is_not_admitted() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let _receiver = request_change(&mut cluster, add(4));

    // It answers, but only to say it has nothing yet (match 0 < commit 1).
    let term = cluster.persistent.current_term;
    cluster.handle_rpc(4, append_ack(term, cluster.heartbeat_seq, false, 0));
    settle(&mut cluster);

    assert_eq!(config_entry_commands(&cluster).len(), 0);
    assert_eq!(members(&cluster), vec![1, 2, 3]);
    assert!(cluster.learners.contains_key(&4));
}

#[test]
fn a_caught_up_learner_is_admitted_and_the_new_configuration_applies_at_once() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let mut receiver = request_change(&mut cluster, add(4));

    ack(&mut cluster, 4, 1); // caught up to the commit index

    assert_eq!(
        config_entry_commands(&cluster),
        vec![Command::AddNode {
            id: 4,
            addr: "node4:7000".into()
        }]
    );
    assert_eq!(
        members(&cluster),
        vec![1, 2, 3, 4],
        "in effect on append, before commit"
    );
    assert!(cluster.learners.is_empty(), "no longer a learner");
    assert_eq!(
        cluster.volatile.commit_index, 1,
        "the entry itself is not committed yet"
    );
    assert!(receiver.try_recv().is_err(), "still waiting for the commit");
}

#[test]
fn once_a_member_is_added_a_majority_of_the_larger_cluster_is_needed() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let mut receiver = request_change(&mut cluster, add(4));
    ack(&mut cluster, 4, 1); // AddNode appended at index 2, members {1,2,3,4}, quorum 3

    ack(&mut cluster, 2, 2); // leader + node 2 = 2 of 4: NOT a majority any more
    assert_eq!(cluster.volatile.commit_index, 1);
    assert!(receiver.try_recv().is_err());

    ack(&mut cluster, 3, 2); // leader + 2 + 3 = 3 of 4
    assert_eq!(cluster.volatile.commit_index, 2);
    match receiver.try_recv() {
        Ok(AdminResult::Applied { members }) => assert_eq!(members, vec![1, 2, 3, 4]),
        other => panic!("expected Applied, got {other:?}"),
    }
}

#[test]
fn a_learner_acknowledging_a_write_does_not_commit_it() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let _add = request_change(&mut cluster, add(4));

    let (put, _put_rx) = put_command_with_receiver("k", "v"); // index 2
    cluster.handle_client_command(put);
    ack(&mut cluster, 4, 2); // the learner has it; no voting member besides the leader does

    assert_eq!(
        cluster.volatile.commit_index, 1,
        "a learner's copy is not a vote"
    );
}

#[test]
fn a_learner_whose_acknowledgements_arrive_does_not_keep_a_dead_cluster_alive() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let _add = request_change(&mut cluster, add(4));
    cluster.handle_rpc(4, append_ack(1, cluster.heartbeat_seq, true, 1));

    age_all_acks(&mut cluster);
    // Only the learner (not a member) answers now; members 2 and 3 are silent.
    cluster
        .leader_state
        .record_ack(4, std::time::Instant::now());
    cluster.check_quorum();

    assert_eq!(
        cluster.volatile.role,
        Role::Follower,
        "check-quorum ignores learners"
    );
}

#[test]
fn only_one_membership_change_may_be_in_flight() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);

    let _first = request_change(&mut cluster, add(4));
    // While the new node is catching up...
    assert_eq!(
        rejected(request_change(&mut cluster, add(5))),
        AdminRejection::ChangeInProgress
    );
    assert_eq!(
        rejected(request_change(&mut cluster, remove(3))),
        AdminRejection::ChangeInProgress
    );

    // ...and while its entry is committing.
    ack(&mut cluster, 4, 1);
    assert_eq!(
        rejected(request_change(&mut cluster, add(5))),
        AdminRejection::ChangeInProgress
    );

    // Once it has committed, the next change is allowed.
    ack(&mut cluster, 2, 2);
    ack(&mut cluster, 3, 2);
    let receiver = request_change(&mut cluster, remove(3));
    drop(receiver);
    assert_eq!(config_entry_commands(&cluster).len(), 2);
}

#[test]
fn adding_a_member_or_removing_a_stranger_is_refused_and_logs_nothing() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let before = cluster.log.last_index();
    assert_eq!(
        rejected(request_change(&mut cluster, add(2))),
        AdminRejection::AlreadyMember
    );
    assert_eq!(
        rejected(request_change(&mut cluster, remove(9))),
        AdminRejection::NotMember
    );
    assert_eq!(
        rejected(request_change(
            &mut cluster,
            MembershipChange::Add {
                id: 4,
                addr: "  ".into()
            }
        )),
        AdminRejection::BadAddress
    );
    assert_eq!(cluster.log.last_index(), before);
    assert!(cluster.learners.is_empty());
}

#[test]
fn the_last_member_cannot_be_removed() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    cluster.begin_election(); // a one-node cluster elects itself
    settle(&mut cluster);
    assert_eq!(cluster.volatile.role, Role::Leader);
    assert_eq!(
        rejected(request_change(&mut cluster, remove(1))),
        AdminRejection::LastMember
    );
}

#[test]
fn a_removal_takes_effect_on_append_and_lowers_the_bar_for_commit() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let mut receiver = request_change(&mut cluster, remove(3));

    assert_eq!(members(&cluster), vec![1, 2], "in effect before it commits");
    assert_eq!(cluster.volatile.commit_index, 1);
    assert!(receiver.try_recv().is_err());

    // Node 3 never answers. Leader + node 2 is all of the new two-node cluster.
    ack(&mut cluster, 2, 2);
    assert_eq!(cluster.volatile.commit_index, 2);
    match receiver.try_recv() {
        Ok(AdminResult::Applied { members }) => assert_eq!(members, vec![1, 2]),
        other => panic!("expected Applied, got {other:?}"),
    }
}

#[test]
fn a_removed_peer_is_still_sent_the_entry_until_it_commits_and_then_forgotten() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    drain(&mut outputs, 3);

    let _receiver = request_change(&mut cluster, remove(3));
    let sent = drain(&mut outputs, 3);
    assert!(
        sent.iter()
            .any(|m| matches!(m, RpcMessage::AppendEntries(_))),
        "so the removed node can learn it was removed"
    );
    assert!(cluster.peer_outboxes.contains_key(&3));

    ack(&mut cluster, 2, 2); // commits and applies the removal
    assert!(
        !cluster.peer_outboxes.contains_key(&3),
        "forgotten once the removal committed"
    );
    assert!(!cluster.leader_state.match_index.contains_key(&3));
}

#[test]
fn a_leader_that_removes_itself_steps_down_only_after_the_removal_commits() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let mut receiver = request_change(&mut cluster, remove(1));

    assert_eq!(members(&cluster), vec![2, 3]);
    assert_eq!(
        cluster.volatile.role,
        Role::Leader,
        "it keeps leading until the change commits"
    );

    // The leader's own copy does not count: it is no longer a voter. One of two
    // remaining members is not a majority of them.
    ack(&mut cluster, 2, 2);
    assert_eq!(cluster.volatile.commit_index, 1);
    assert_eq!(cluster.volatile.role, Role::Leader);

    ack(&mut cluster, 3, 2);
    assert_eq!(cluster.volatile.commit_index, 2);
    match receiver.try_recv() {
        Ok(AdminResult::Applied { members }) => assert_eq!(members, vec![2, 3]),
        other => panic!("expected Applied, got {other:?}"),
    }
    assert_eq!(
        cluster.volatile.role,
        Role::Follower,
        "handed over once committed"
    );
}

#[test]
fn a_node_that_is_not_a_member_never_campaigns() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    // The leader tells this node that it has been removed.
    cluster.handle_rpc(
        2,
        append_request(
            1,
            2,
            0,
            0,
            vec![LogEntry {
                term: 1,
                index: 1,
                command: Command::RemoveNode { id: 1 }.encode().unwrap(),
            }],
        ),
    );
    assert_eq!(members(&cluster), vec![2, 3]);
    drain(&mut outputs, 2);
    drain(&mut outputs, 3);
    let term = cluster.persistent.current_term;

    forget_leader_contact(&mut cluster);
    cluster.begin_pre_vote();

    assert!(drain(&mut outputs, 2).is_empty(), "no pre-vote sent");
    assert!(drain(&mut outputs, 3).is_empty(), "no pre-vote sent");
    assert!(cluster.pre_vote.is_none());
    assert_eq!(cluster.persistent.current_term, term, "and no term change");
}

#[test]
fn a_follower_puts_a_configuration_entry_into_effect_on_append_and_undoes_it_on_truncation() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, connections) = make_cluster_recording(dir.path(), &[2, 3]);
    let add4 = LogEntry {
        term: 1,
        index: 2,
        command: Command::AddNode {
            id: 4,
            addr: "node4:7000".into(),
        }
        .encode()
        .unwrap(),
    };
    let noop = LogEntry {
        term: 1,
        index: 1,
        command: Command::NoOp.encode().unwrap(),
    };
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![noop, add4]));

    assert_eq!(
        members(&cluster),
        vec![1, 2, 3, 4],
        "in effect though not committed"
    );
    assert!(
        cluster.peer_outboxes.contains_key(&4),
        "and the new member is dialled"
    );
    assert!(connections.lock().unwrap().contains_key(&4));

    // A new leader's log disagrees from index 2 on: the change never happened.
    let replacement = LogEntry {
        term: 2,
        index: 2,
        command: Command::NoOp.encode().unwrap(),
    };
    cluster.handle_rpc(3, append_request(2, 3, 1, 1, vec![replacement]));
    assert_eq!(
        members(&cluster),
        vec![1, 2, 3],
        "a truncated change stops counting"
    );
}

#[test]
fn the_membership_is_rebuilt_from_the_log_after_a_restart() {
    let dir = TestDir::new();
    {
        let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
        let entries = vec![
            LogEntry {
                term: 1,
                index: 1,
                command: Command::NoOp.encode().unwrap(),
            },
            LogEntry {
                term: 1,
                index: 2,
                command: Command::AddNode {
                    id: 4,
                    addr: "node4:7000".into(),
                }
                .encode()
                .unwrap(),
            },
            LogEntry {
                term: 1,
                index: 3,
                command: Command::RemoveNode { id: 3 }.encode().unwrap(),
            },
        ];
        cluster.handle_rpc(2, append_request(1, 2, 0, 0, entries));
        assert_eq!(members(&cluster), vec![1, 2, 4]);
    }

    // Restarted with the ORIGINAL peer list: the log, not the environment, wins.
    let (restarted, _outputs, connections) = make_cluster_recording(dir.path(), &[2, 3]);
    assert_eq!(members(&restarted), vec![1, 2, 4]);
    assert!(
        connections.lock().unwrap().contains_key(&4),
        "dials the member it learned of"
    );
    assert!(
        !restarted.peer_outboxes.contains_key(&3),
        "and drops the one removed"
    );
}

#[test]
fn votes_and_pre_votes_from_a_non_member_are_refused_without_side_effects() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    forget_leader_contact(&mut cluster);
    cluster.persistent.current_term = 3;

    // Node 9 is not in the cluster.
    cluster.handle_rpc(9, vote_request(7, 9));
    cluster.handle_rpc(9, pre_vote_request(8, 9));

    assert_eq!(
        cluster.persistent.current_term, 3,
        "a stranger cannot bump our term"
    );
    assert_eq!(cluster.persistent.voted_for, None, "nor spend our vote");
    let _ = &mut outputs; // replies to node 9 go nowhere: it has no connection
}

#[test]
fn a_removed_node_is_denied_a_pre_vote_it_could_otherwise_win() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    // Node 3 is removed; the entry is only appended, so we still have a
    // connection to it and can see exactly how we answer it.
    let removal = LogEntry {
        term: 1,
        index: 1,
        command: Command::RemoveNode { id: 3 }.encode().unwrap(),
    };
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, vec![removal]));
    assert_eq!(members(&cluster), vec![1, 2]);
    drain(&mut outputs, 2);
    drain(&mut outputs, 3);
    forget_leader_contact(&mut cluster); // no active leader: a member would win this

    // Its log is as up to date as ours, so only its membership can deny it.
    cluster.handle_rpc(
        3,
        RpcMessage::PreVote(PreVoteRequest {
            term: 2,
            candidate_id: 3,
            last_log_index: 1,
            last_log_term: 1,
        }),
    );
    match drain(&mut outputs, 3).pop() {
        Some(RpcMessage::PreVoteResponse(resp)) => {
            assert!(
                !resp.vote_granted,
                "a removed node must not be granted a pre-vote"
            )
        }
        other => panic!("expected a pre-vote answer, got {other:?}"),
    }

    cluster.handle_rpc(
        3,
        RpcMessage::RequestVote(RequestVoteRequest {
            term: 2,
            candidate_id: 3,
            last_log_index: 1,
            last_log_term: 1,
        }),
    );
    assert!(!vote_reply(&mut outputs, 3).vote_granted);
    assert_eq!(cluster.persistent.voted_for, None);
}

#[test]
fn a_vote_request_from_a_member_is_still_honoured() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.handle_rpc(2, vote_request(1, 2));
    assert!(vote_reply(&mut outputs, 2).vote_granted);
}

#[test]
fn a_learner_that_never_catches_up_is_abandoned_and_forgotten() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.config.catch_up_timeout = Duration::ZERO;
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let before = cluster.log.last_index();

    let receiver = request_change(&mut cluster, add(4));

    assert_eq!(rejected(receiver), AdminRejection::CatchUpFailed);
    assert!(cluster.learners.is_empty());
    assert!(
        !cluster.peer_outboxes.contains_key(&4),
        "its connection is dropped"
    );
    assert_eq!(cluster.log.last_index(), before, "nothing was logged");

    // The slot is free again.
    cluster.config.catch_up_timeout = Duration::from_secs(60);
    let receiver = request_change(&mut cluster, add(4));
    drop(receiver);
    assert!(cluster.learners.contains_key(&4));
}

#[test]
fn a_caller_that_gives_up_cancels_an_add_that_is_still_catching_up() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let receiver = request_change(&mut cluster, add(4));
    assert!(cluster.learners.contains_key(&4));

    drop(receiver); // the HTTP request timed out
    settle(&mut cluster);

    assert!(cluster.learners.is_empty());
    assert!(cluster.pending_admin.is_none(), "the slot is free");
}

#[test]
fn losing_leadership_fails_a_change_in_progress_and_drops_its_learner() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let mut receiver = request_change(&mut cluster, add(4));

    cluster.handle_rpc(2, higher_term_response(5));

    assert!(matches!(
        receiver.try_recv(),
        Ok(AdminResult::LeadershipLost)
    ));
    assert!(cluster.learners.is_empty());
    assert!(!cluster.peer_outboxes.contains_key(&4));
    assert!(cluster.pending_admin.is_none());
}

#[test]
fn growing_a_single_node_cluster_needs_the_new_node_to_commit_anything() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[]);
    cluster.begin_election();
    settle(&mut cluster);
    assert_eq!(cluster.volatile.role, Role::Leader);
    assert_eq!(
        cluster.volatile.commit_index, 1,
        "a lone node commits its own no-op"
    );

    let mut receiver = request_change(&mut cluster, add(2));
    ack(&mut cluster, 2, 1); // caught up: AddNode appended, members {1,2}, quorum 2
    assert_eq!(members(&cluster), vec![1, 2]);
    assert_eq!(cluster.volatile.commit_index, 1, "needs node 2's copy now");
    assert!(receiver.try_recv().is_err());

    ack(&mut cluster, 2, 2);
    assert_eq!(cluster.volatile.commit_index, 2);
    assert!(matches!(
        receiver.try_recv(),
        Ok(AdminResult::Applied { .. })
    ));
}

#[test]
fn members_and_learners_are_published_in_the_snapshot() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    let snapshots = cluster.snapshot_tx.subscribe();
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let _receiver = request_change(&mut cluster, add(4));
    cluster.publish_snapshot();

    let snapshot = snapshots.borrow().clone();
    assert_eq!(snapshot.members, vec![1, 2, 3]);
    assert_eq!(snapshot.learners, vec![4]);
}

/// Puts the deadline of the add in progress into the past, runs the check, and says whether the
/// attempt is still on.
fn outlives_its_deadline(cluster: &mut Cluster) -> bool {
    if let Some(PendingAdmin {
        stage: AdminStage::CatchingUp { deadline, .. },
        ..
    }) = &mut cluster.pending_admin
    {
        *deadline = Instant::now() - Duration::from_millis(1);
    }
    cluster.drive_admin();
    cluster.pending_admin.is_some()
}

/// Copying much data takes far longer than any fixed limit.
#[test]
fn a_learner_has_as_long_as_it_keeps_making_progress() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    for i in 0..5 {
        cluster.handle_client_commands(vec![put_command(&format!("k{i}"), "v")]);
    }
    let last = cluster.log.last_index();
    ack(&mut cluster, 2, last);
    let receiver = request_change(&mut cluster, add(4));

    for matched in 1..last {
        cluster.leader_state.match_index.insert(4, matched);
        assert!(outlives_its_deadline(&mut cluster), "it has {matched} now");
    }
    assert!(!outlives_its_deadline(&mut cluster), "nothing new");
    assert_eq!(rejected(receiver), AdminRejection::CatchUpFailed);
}

#[test]
fn a_learner_that_installs_what_it_received_or_waits_for_the_snapshot_is_not_given_up() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    let _receiver = request_change(&mut cluster, add(4));
    let source: Arc<dyn raft_core::SnapshotSource> = Arc::new(vec![0u8; 100]);
    let mut sender = SnapshotSender::new(1, 1, source, 1);
    sender.acknowledge(40);
    cluster.snapshot_sends.insert(4, sender);
    let now = raft_core::clock::now();
    cluster.leader_state.record_ack(4, now);
    assert!(outlives_its_deadline(&mut cluster), "40 bytes are new");

    let sender = cluster.snapshot_sends.get_mut(&4).unwrap();
    sender.next_chunk(100, 1, 1, 0).unwrap();
    sender.acknowledge(100);
    for _ in 0..3 {
        assert!(outlives_its_deadline(&mut cluster), "it is installing it");
    }

    // Not if nobody has heard from it.
    cluster.leader_state.last_ack.remove(&4);
    assert!(!outlives_its_deadline(&mut cluster));
}
