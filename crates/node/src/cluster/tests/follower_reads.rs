//! Linearizable reads answered by a follower, and the leader's side of them.

use super::membership::settle;
use super::*;

/// Node 1 follows node 2 in term 1 and holds `k` = `old`, entry 1, committed.
fn follower(dir: &TestDir) -> (Cluster, Outputs) {
    let (mut cluster, mut outputs) = make_cluster_with_mode(dir.path(), &[2, 3], ReadMode::AnyNode);
    let command = put_command("k", "old").command.encode().unwrap();
    let first = LogEntry {
        term: 1,
        index: 1,
        command,
    };
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, vec![first], 1));
    pass(&mut cluster);
    assert_eq!(cluster.volatile.last_applied, 1);
    drain(&mut outputs, 2);
    (cluster, outputs)
}

/// What the event loop does after every event.
fn pass(cluster: &mut Cluster) {
    cluster.apply_committed_entries();
    cluster.drive_reads();
}

fn ask(cluster: &mut Cluster, key: &str) -> oneshot::Receiver<QueryResult> {
    let (query, reply) = read_query(key);
    cluster.handle_client_query(query);
    pass(cluster);
    reply
}

/// The questions sent to `peer` since the last look.
fn questions(outputs: &mut Outputs, peer: NodeId) -> Vec<u64> {
    drain(outputs, peer)
        .into_iter()
        .filter_map(|msg| match msg {
            RpcMessage::ReadIndex(req) => Some(req.id),
            _ => None,
        })
        .collect()
}

fn answers(outputs: &mut Outputs, peer: NodeId) -> Vec<(u64, Option<u64>)> {
    drain(outputs, peer)
        .into_iter()
        .filter_map(|msg| match msg {
            RpcMessage::ReadIndexResponse(resp) => Some((resp.id, resp.read_index)),
            _ => None,
        })
        .collect()
}

fn answer(cluster: &mut Cluster, from: NodeId, id: u64, read_index: Option<u64>) {
    let resp = ReadIndexResponse { id, read_index };
    cluster.handle_rpc(from, RpcMessage::ReadIndexResponse(resp));
    pass(cluster);
}

/// The entry that makes `k` = `new`, entry 2, committed.
fn hear_of_the_new_value(cluster: &mut Cluster) {
    let second = LogEntry {
        term: 1,
        index: 2,
        command: put_command("k", "new").command.encode().unwrap(),
    };
    cluster.handle_rpc(2, append_request_committing(1, 2, 1, 1, vec![second], 2));
    pass(cluster);
}

fn value(reply: &mut oneshot::Receiver<QueryResult>) -> Option<Vec<u8>> {
    match reply.try_recv() {
        Ok(QueryResult::FollowerValue(value)) => value,
        other => panic!("expected a follower's answer, got {other:?}"),
    }
}

fn redirected_to(reply: &mut oneshot::Receiver<QueryResult>) -> Option<NodeId> {
    match reply.try_recv() {
        Ok(QueryResult::NotLeader { leader_hint }) => leader_hint,
        other => panic!("expected a redirect, got {other:?}"),
    }
}

#[test]
fn a_follower_answers_once_it_has_applied_what_the_leader_says_is_committed() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);
    let mut reply = ask(&mut cluster, "k");
    let asked = questions(&mut outputs, 2);
    assert_eq!(asked.len(), 1);
    assert!(reply.try_recv().is_err(), "it holds a value, but which?");

    // Entry 2 is committed and this node has not heard of it.
    answer(&mut cluster, 2, asked[0], Some(2));
    assert!(reply.try_recv().is_err());
    hear_of_the_new_value(&mut cluster);
    assert_eq!(value(&mut reply), Some(b"new".to_vec()));
    assert_eq!(cluster.follower_reads.answered, 1);
}

#[test]
fn a_follower_lists_keys_with_the_same_proof() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);
    let (respond_to, mut reply) = oneshot::channel();
    let read = Read::Keys(storage::Listing {
        prefix: "k".into(),
        after: None,
        limit: 10,
        max_bytes: 1000,
        values: true,
    });
    cluster.handle_client_query(ClientQuery { read, respond_to });
    pass(&mut cluster);
    let asked = questions(&mut outputs, 2);
    answer(&mut cluster, 2, asked[0], Some(2));
    assert!(reply.try_recv().is_err());
    hear_of_the_new_value(&mut cluster);
    let Ok(QueryResult::Page {
        page,
        from_follower: true,
    }) = reply.try_recv()
    else {
        panic!("expected a page from a follower");
    };
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].value, Some(b"new".to_vec()));
}

#[test]
fn reads_that_arrive_while_a_question_is_open_wait_for_the_next_one() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);
    let mut first = ask(&mut cluster, "k");
    let open = questions(&mut outputs, 2);
    let mut second = ask(&mut cluster, "k");
    let mut third = ask(&mut cluster, "other");
    assert!(questions(&mut outputs, 2).is_empty(), "one at a time");

    answer(&mut cluster, 2, open[0], Some(1));
    assert_eq!(value(&mut first), Some(b"old".to_vec()));
    assert!(second.try_recv().is_err(), "it arrived after the question");

    let next = questions(&mut outputs, 2);
    assert_eq!(next.len(), 1, "one question for both");
    assert_ne!(next, open);
    answer(&mut cluster, 2, next[0], Some(2));
    hear_of_the_new_value(&mut cluster);
    assert_eq!(value(&mut second), Some(b"new".to_vec()));
    assert_eq!(value(&mut third), None);
}

#[test]
fn an_answer_to_another_question_is_ignored_even_one_from_before_a_restart() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);
    let mut reply = ask(&mut cluster, "k");
    let asked = questions(&mut outputs, 2);
    answer(&mut cluster, 2, asked[0].wrapping_sub(1), Some(1));
    assert!(reply.try_recv().is_err());

    // The numbers do not start over with the process.
    let starts: std::collections::HashSet<u64> = (0..8)
        .map(|_| {
            let dir = TestDir::new();
            let (mut cluster, mut outputs) = follower(&dir);
            let _reply = ask(&mut cluster, "k");
            questions(&mut outputs, 2)[0]
        })
        .collect();
    assert_eq!(starts.len(), 8);
}

#[test]
fn a_read_goes_to_the_leader_if_the_follower_cannot_answer_it() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);

    // The node asked does not lead (any more).
    let mut reply = ask(&mut cluster, "k");
    let asked = questions(&mut outputs, 2);
    answer(&mut cluster, 2, asked[0], None);
    assert_eq!(redirected_to(&mut reply), None, "not back to the same node");

    // Another node has taken over.
    let mut reply = ask(&mut cluster, "k");
    cluster.handle_rpc(3, append_request(2, 3, 1, 1, vec![]));
    pass(&mut cluster);
    assert_eq!(redirected_to(&mut reply), Some(3));

    // Its queue to the leader is gone.
    cluster.peer_outboxes.remove(&3);
    let mut reply = ask(&mut cluster, "k");
    assert_eq!(redirected_to(&mut reply), Some(3));

    // No leader is known.
    cluster.known_leader = None;
    let mut reply = ask(&mut cluster, "k");
    assert_eq!(redirected_to(&mut reply), None);
}

/// Both a question without an answer and an index this node does not reach.
#[tokio::test(start_paused = true)]
async fn a_read_that_waits_too_long_goes_to_the_leader() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);
    let limit = cluster.election_timeout.min;

    let mut unanswered = ask(&mut cluster, "k");
    questions(&mut outputs, 2);
    tokio::time::advance(limit / 2).await;
    let mut behind_it = ask(&mut cluster, "k");
    tokio::time::advance(limit / 2 - Duration::from_millis(1)).await;
    pass(&mut cluster);
    assert!(unanswered.try_recv().is_err(), "not yet");
    tokio::time::advance(Duration::from_millis(1)).await;
    pass(&mut cluster);
    assert_eq!(redirected_to(&mut unanswered), Some(2));

    // The one behind it is asked about now, and the answer is out of reach.
    let asked = questions(&mut outputs, 2);
    answer(&mut cluster, 2, asked[0], Some(9));
    assert!(behind_it.try_recv().is_err());
    tokio::time::advance(limit / 2).await;
    pass(&mut cluster);
    assert_eq!(redirected_to(&mut behind_it), Some(2));
    assert_eq!(cluster.follower_reads.answered, 0);
}

#[test]
fn a_follower_holds_a_limited_number_of_reads() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = follower(&dir);
    cluster.config.limits.channel_capacity = 2;
    let _first = ask(&mut cluster, "k");
    let _second = ask(&mut cluster, "k");
    let mut third = ask(&mut cluster, "k");
    assert!(matches!(third.try_recv(), Ok(QueryResult::Overloaded)));
}

#[test]
fn a_follower_that_is_not_to_answer_reads_asks_nothing() {
    for mode in [ReadMode::Linearizable, ReadMode::Local] {
        let dir = TestDir::new();
        let (mut cluster, mut outputs) = follower(&dir);
        cluster.config.read_mode = mode;
        let mut reply = ask(&mut cluster, "k");
        assert_eq!(redirected_to(&mut reply), Some(2));
        assert!(questions(&mut outputs, 2).is_empty());
    }
}

#[test]
fn reads_waiting_on_a_follower_that_stops_are_redirected() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = follower(&dir);
    let mut confirmed = ask(&mut cluster, "k");
    let asked = questions(&mut outputs, 2);
    answer(&mut cluster, 2, asked[0], Some(9));
    let mut open = ask(&mut cluster, "k");
    let mut queued = ask(&mut cluster, "k");
    cluster.answer_queued_requests();
    for reply in [&mut confirmed, &mut open, &mut queued] {
        assert_eq!(redirected_to(reply), Some(2));
    }
}

// ---- the leader's side ------------------------------------------------------

fn question(cluster: &mut Cluster, from: NodeId, id: u64) {
    cluster.handle_rpc(from, RpcMessage::ReadIndex(ReadIndexRequest { id }));
    pass(cluster);
}

/// Node 1 leads in term 1; its no-op, entry 1, is committed if `settled`.
fn leader(dir: &TestDir, settled: bool) -> (Cluster, Outputs) {
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    if settled {
        cluster.handle_rpc(2, append_ack(1, 1, true, 1));
    }
    settle(&mut cluster);
    drain(&mut outputs, 3);
    (cluster, outputs)
}

#[test]
fn a_leader_answers_only_after_a_majority_confirms_a_round_that_began_after_the_question() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader(&dir, true);
    question(&mut cluster, 3, 70);
    assert_eq!(cluster.heartbeat_seq, 2, "the question begins a round");
    cluster.handle_rpc(2, append_ack(1, 1, true, 1));
    pass(&mut cluster);
    assert!(answers(&mut outputs, 3).is_empty(), "that round is older");
    cluster.handle_rpc(2, append_ack(1, 2, true, 1));
    pass(&mut cluster);
    assert_eq!(answers(&mut outputs, 3), vec![(70, Some(1))]);
    pass(&mut cluster);
    assert!(answers(&mut outputs, 3).is_empty(), "once");
}

#[test]
fn a_new_leader_names_its_own_first_entry_before_that_is_committed() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader(&dir, false);
    assert_eq!(cluster.volatile.commit_index, 0);
    question(&mut cluster, 3, 70);
    // They follow it, but do not have the entry yet.
    cluster.handle_rpc(2, append_ack(1, 2, false, 0));
    pass(&mut cluster);
    assert_eq!(answers(&mut outputs, 3), vec![(70, Some(1))]);
}

#[test]
fn a_node_that_does_not_lead_or_stops_leading_says_so() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader(&dir, true);
    question(&mut cluster, 3, 70);
    cluster.handle_rpc(2, higher_term_response(5));
    pass(&mut cluster);
    assert_eq!(answers(&mut outputs, 3), vec![(70, None)]);
    question(&mut cluster, 3, 71);
    assert_eq!(answers(&mut outputs, 3), vec![(71, None)]);
}
