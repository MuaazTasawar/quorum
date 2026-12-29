//! Bounded AppendEntries messages and how much may be unconfirmed per follower.

use super::*;

/// The entry indexes each AppendEntries message carries, in order.
fn carried(messages: &[RpcMessage]) -> Vec<Vec<u64>> {
    messages
        .iter()
        .filter_map(|m| match m {
            RpcMessage::AppendEntries(r) => Some(r.entries.iter().map(|e| e.index).collect()),
            _ => None,
        })
        .collect()
}

/// A leader whose messages hold about two of the writes `write_batch` makes. Peer 2 has
/// confirmed the new leader's no-op (index 1); peer 3 has not answered anything.
fn leader_with_small_messages(dir: &TestDir) -> (Cluster, Outputs) {
    let (mut cluster, mut outputs) = make_cluster_with_limits(
        dir.path(),
        &[2, 3],
        Limits {
            max_append_bytes: 500,
            ..Limits::default()
        },
    );
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    let term = cluster.persistent.current_term;
    cluster.handle_rpc(2, append_ack(term, cluster.heartbeat_seq, true, 1));
    drain(&mut outputs, 2);
    drain(&mut outputs, 3);
    (cluster, outputs)
}

/// `count` writes of about 220 bytes each, in one batch.
fn write_batch(cluster: &mut Cluster, count: usize) {
    let value = "x".repeat(200);
    cluster.handle_client_commands(
        (0..count)
            .map(|i| put_command(&format!("k{i}"), &value))
            .collect(),
    );
}

fn answer(cluster: &mut Cluster, from: NodeId, success: bool, match_index: u64, hint: u64) {
    let term = cluster.persistent.current_term;
    cluster.handle_rpc(
        from,
        RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
            term,
            success,
            conflict_index: (!success).then_some(hint),
            match_index,
            seq: cluster.heartbeat_seq,
        }),
    );
}

#[test]
fn a_message_carries_no_more_than_the_limit() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_small_messages(&dir);
    write_batch(&mut cluster, 6);
    assert_eq!(carried(&drain(&mut outputs, 2)), vec![vec![2, 3]]);
}

#[test]
fn each_answer_lets_the_next_message_go_until_the_follower_has_everything() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_small_messages(&dir);
    write_batch(&mut cluster, 6); // 2..=7
    assert_eq!(carried(&drain(&mut outputs, 2)), vec![vec![2, 3]]);

    answer(&mut cluster, 2, true, 3, 0);
    assert_eq!(carried(&drain(&mut outputs, 2)), vec![vec![4, 5]]);
    answer(&mut cluster, 2, true, 5, 0);
    assert_eq!(carried(&drain(&mut outputs, 2)), vec![vec![6, 7]]);
    answer(&mut cluster, 2, true, 7, 0);
    assert!(
        drain(&mut outputs, 2).is_empty(),
        "nothing left to send, so nothing is sent until the next heartbeat"
    );
    assert_eq!(cluster.leader_state.match_index[&2], 7);
}

#[test]
fn a_follower_that_does_not_answer_gets_a_few_messages_and_then_only_heartbeats() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_small_messages(&dir);
    // The no-op went to node 3 at election and is still unconfirmed: one in flight.
    for _ in 0..6 {
        write_batch(&mut cluster, 2);
    }
    let sent = carried(&drain(&mut outputs, 3));
    assert_eq!(sent.len(), 6, "every round still reaches it");
    let with_entries: Vec<_> = sent.iter().filter(|e| !e.is_empty()).collect();
    assert_eq!(
        with_entries.len(),
        raft_core::MAX_APPENDS_IN_FLIGHT - 1,
        "{sent:?}"
    );
    assert_eq!(with_entries[0], &vec![2, 3], "each entry once, in order");
    assert_eq!(with_entries[2], &vec![6, 7]);

    // The heartbeat asks where it is, past what is on its way.
    cluster.heartbeat_tick();
    match drain(&mut outputs, 3).pop() {
        Some(RpcMessage::AppendEntries(r)) => {
            assert!(r.entries.is_empty());
            assert_eq!(r.prev_log_index, 7);
        }
        other => panic!("expected a heartbeat, got {other:?}"),
    }

    // It had them all: one answer frees the window and the rest follows.
    answer(&mut cluster, 3, true, 7, 0);
    assert_eq!(carried(&drain(&mut outputs, 3)), vec![vec![8, 9]]);
}

#[test]
fn a_lost_message_is_noticed_from_the_gap_and_sent_again() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_small_messages(&dir);
    write_batch(&mut cluster, 2); // 2..=3
    write_batch(&mut cluster, 2); // 4..=5
    let sent = carried(&drain(&mut outputs, 2));
    assert_eq!(sent, vec![vec![2, 3], vec![4, 5]]);

    // [2, 3] never arrived, so the follower refuses [4, 5]: its log ends at 1.
    answer(&mut cluster, 2, false, 0, 1);
    assert_eq!(
        carried(&drain(&mut outputs, 2)),
        vec![vec![2, 3]],
        "sent again from where the follower is, at once"
    );
    answer(&mut cluster, 2, true, 3, 0);
    assert_eq!(carried(&drain(&mut outputs, 2)), vec![vec![4, 5]]);
}

#[test]
fn a_message_the_queue_had_no_room_for_does_not_count_as_sent() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_with_limits(
        dir.path(),
        &[2, 3],
        Limits {
            channel_capacity: 2,
            max_append_bytes: 500,
            ..Limits::default()
        },
    );
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // the no-op takes one place in node 2's queue
    cluster.send_to(2, append_ack(1, 0, true, 0)); // and something else the other
    write_batch(&mut cluster, 2); // 2..=3: dropped
    drain(&mut outputs, 2);
    answer(&mut cluster, 2, true, 1, 0);
    assert_eq!(
        carried(&drain(&mut outputs, 2)),
        vec![vec![2, 3]],
        "what was dropped is what goes next"
    );
}

#[test]
fn a_new_leader_starts_with_nothing_in_flight() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_small_messages(&dir);
    write_batch(&mut cluster, 2);
    assert!(!cluster.leader_state.flow.is_empty());
    cluster.handle_rpc(2, higher_term_response(5));
    cluster.persistent.current_term = 6;
    cluster.become_leader();
    assert!(cluster
        .leader_state
        .flow
        .values()
        .all(|f| f.in_flight() <= 1));
}

/// Like a member that came back without its log, or whose disk cannot keep up. Every refusal used
/// to be answered with another full message, until the queue to it held a gigabyte.
#[test]
fn a_follower_that_only_refuses_is_sent_entries_once_and_then_asked_with_each_heartbeat() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_small_messages(&dir);
    write_batch(&mut cluster, 6);
    drain(&mut outputs, 2);
    for _ in 0..50 {
        answer(&mut cluster, 2, false, 0, 0);
    }
    assert_eq!(carried(&drain(&mut outputs, 2)), vec![vec![2, 3]], "once");
    for _ in 0..3 {
        cluster.heartbeat_tick();
        answer(&mut cluster, 2, false, 0, 0);
        assert_eq!(carried(&drain(&mut outputs, 2)), vec![Vec::<u64>::new()]);
    }

    // As soon as it accepts one, it is sent the rest.
    cluster.heartbeat_tick();
    answer(&mut cluster, 2, true, 1, 0);
    let sent = carried(&drain(&mut outputs, 2));
    assert_eq!(sent, vec![vec![], vec![2, 3]]);
}
