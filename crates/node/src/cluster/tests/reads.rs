//! Linearizable reads (ReadIndex) and local reads.

use super::*;

// ---- linearizable reads (ReadIndex) -------------------------------------

#[test]
fn a_read_is_not_answered_until_a_majority_confirms_a_round_that_began_after_it() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);

    let (query, mut reply) = read_query("k");
    cluster.handle_client_query(query);
    assert_eq!(
        cluster.heartbeat_seq, 2,
        "the read must start a fresh round"
    );
    cluster.complete_ready_reads();
    assert!(reply.try_recv().is_err(), "nobody has answered round 2 yet");

    // A late answer to the OLD round 1 proves nothing about this moment.
    cluster.handle_rpc(2, append_ack(1, 1, true, 1));
    cluster.complete_ready_reads();
    assert!(
        reply.try_recv().is_err(),
        "an answer to an earlier round must not count"
    );

    // Node 2 answers round 2: the leader plus node 2 is a majority of 3.
    cluster.handle_rpc(2, append_ack(1, 2, true, 1));
    cluster.complete_ready_reads();
    assert!(matches!(reply.try_recv(), Ok(QueryResult::Value(None))));
}

#[test]
fn a_read_waits_for_a_new_leaders_first_commit_even_after_leadership_is_proven() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // no-op at index 1, NOT yet committed

    let (query, mut reply) = read_query("k");
    cluster.handle_client_query(query); // round 2

    // Both followers answer round 2, but neither has stored the no-op, so it
    // stays uncommitted: leadership is proven, the commit index is not trusted.
    cluster.handle_rpc(2, append_ack(1, 2, false, 0));
    cluster.handle_rpc(3, append_ack(1, 2, false, 0));
    cluster.apply_committed_entries();
    cluster.complete_ready_reads();
    assert!(
        reply.try_recv().is_err(),
        "must not answer before the leader's own no-op has committed"
    );

    // Node 2 now stores the no-op: it commits, is applied, and the read completes.
    cluster.handle_rpc(2, append_ack(1, 2, true, 1));
    cluster.apply_committed_entries();
    cluster.complete_ready_reads();
    assert!(matches!(reply.try_recv(), Ok(QueryResult::Value(None))));
}

fn answered(reply: &mut oneshot::Receiver<QueryResult>) -> bool {
    matches!(reply.try_recv(), Ok(QueryResult::Value(None)))
}

#[test]
fn reads_that_arrive_during_a_round_share_the_next_one() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let ask = |cluster: &mut Cluster, key: &str| {
        let (query, reply) = read_query(key);
        cluster.handle_client_query(query);
        cluster.drive_reads();
        reply
    };
    let mut first = ask(&mut cluster, "a");
    assert_eq!(cluster.heartbeat_seq, 2);
    let mut second = ask(&mut cluster, "b");
    let mut third = ask(&mut cluster, "c");
    // A follower's question waits with them.
    cluster.handle_rpc(3, RpcMessage::ReadIndex(ReadIndexRequest { id: 7 }));
    cluster.drive_reads();
    assert_eq!(cluster.heartbeat_seq, 2, "round 2 is still open");

    // Round 2 is proven: enough for the first read only, the others came after it began.
    cluster.handle_rpc(2, append_ack(1, 2, true, 1));
    cluster.drive_reads();
    assert!(answered(&mut first));
    assert!(second.try_recv().is_err() && third.try_recv().is_err());
    assert_eq!(cluster.remote_reads.len(), 1);
    assert_eq!(cluster.heartbeat_seq, 3, "one round for all of them");

    cluster.handle_rpc(2, append_ack(1, 3, true, 1));
    cluster.drive_reads();
    assert!(answered(&mut second) && answered(&mut third));
    assert!(cluster.remote_reads.is_empty());
    assert_eq!(cluster.heartbeat_seq, 3, "nobody is waiting for another");
}

#[test]
fn a_round_begun_for_a_write_or_by_the_timer_serves_waiting_reads_too() {
    for by_a_write in [true, false] {
        let dir = TestDir::new();
        let mut cluster = settled_leader(&dir);
        let (query, _first) = read_query("a");
        cluster.handle_client_query(query); // round 2, whose answers are all lost
        let (query, mut waiting) = read_query("b");
        cluster.handle_client_query(query);
        if by_a_write {
            cluster.handle_client_command(put_command("k", "v"));
        } else {
            cluster.heartbeat_tick();
        }
        assert_eq!(cluster.heartbeat_seq, 3);
        cluster.handle_rpc(2, append_ack(1, 3, true, 1));
        cluster.drive_reads();
        assert!(answered(&mut waiting), "by a write: {by_a_write}");
        assert_eq!(cluster.heartbeat_seq, 3);
    }
}

#[test]
fn a_read_reflects_writes_that_were_committed_before_it_arrived() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]); // single node: commits immediately
    cluster.begin_election();
    cluster.handle_client_command(put_command("greeting", "hello"));
    cluster.apply_committed_entries();

    let (query, mut reply) = read_query("greeting");
    cluster.handle_client_query(query);
    cluster.complete_ready_reads();

    assert!(matches!(reply.try_recv(), Ok(QueryResult::Value(Some(v))) if v == b"hello".to_vec()));
}

#[test]
fn losing_leadership_redirects_waiting_reads_instead_of_answering_them() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let (query, mut reply) = read_query("k");
    cluster.handle_client_query(query);

    cluster.handle_rpc(2, higher_term_response(7));

    assert_eq!(cluster.volatile.role, Role::Follower);
    assert!(matches!(
        reply.try_recv(),
        Ok(QueryResult::NotLeader { leader_hint: None })
    ));
}

#[test]
fn a_read_deposed_by_a_new_leader_is_redirected_to_that_leader() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let (query, mut reply) = read_query("k");
    cluster.handle_client_query(query);

    cluster.handle_rpc(2, append_request(5, 2, 0, 0, vec![]));

    assert!(matches!(
        reply.try_recv(),
        Ok(QueryResult::NotLeader {
            leader_hint: Some(2)
        })
    ));
}

#[test]
fn a_leader_that_steps_down_for_lack_of_a_majority_redirects_waiting_reads() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let (query, mut reply) = read_query("k");
    cluster.handle_client_query(query);

    age_all_acks(&mut cluster);
    cluster.check_quorum();

    assert_eq!(cluster.volatile.role, Role::Follower);
    assert!(matches!(
        reply.try_recv(),
        Ok(QueryResult::NotLeader { leader_hint: None })
    ));
}

#[test]
fn a_deposed_leader_does_not_name_itself_as_the_leader() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    assert_eq!(cluster.known_leader, Some(1));

    // Deposed by a vote request: nothing tells us who the new leader is.
    cluster.handle_rpc(3, vote_request(9, 3));

    assert_eq!(
        cluster.known_leader, None,
        "must not send clients back to ourselves"
    );
}

#[test]
fn local_read_mode_answers_immediately_without_any_confirmation() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_mode(dir.path(), &[2, 3], ReadMode::Local);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    cluster.kv_store.apply(&Command::Put {
        key: "k".into(),
        value: b"v".to_vec(),
    });

    let (query, mut reply) = read_query("k");
    cluster.handle_client_query(query);

    // No round was started and no follower has answered anything.
    assert!(matches!(reply.try_recv(), Ok(QueryResult::Value(Some(v))) if v == b"v".to_vec()));
    assert!(cluster.pending_reads.is_empty());
}

#[test]
fn abandoned_reads_are_pruned() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let (query, reply) = read_query("k");
    cluster.handle_client_query(query);
    assert_eq!(cluster.pending_reads.len(), 1);

    drop(reply); // the HTTP request timed out
    cluster.prune_abandoned_requests();

    assert!(cluster.pending_reads.is_empty());
}

#[test]
fn every_broadcast_carries_a_new_round_number() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    cluster.broadcast_append_entries();
    cluster.broadcast_append_entries();

    let seqs: Vec<u64> = drain(&mut outputs, 2)
        .into_iter()
        .filter_map(|m| match m {
            RpcMessage::AppendEntries(req) => Some(req.seq),
            _ => None,
        })
        .collect();
    assert_eq!(seqs, vec![1, 2, 3]);
}

#[test]
fn a_follower_echoes_the_round_number_it_was_sent() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let request = RpcMessage::AppendEntries(AppendEntriesRequest {
        term: 1,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit: 0,
        seq: 77,
    });

    cluster.handle_rpc(2, request);

    let sent = drain(&mut outputs, 2);
    assert!(
        matches!(&sent[..], [RpcMessage::AppendEntriesResponse(r)] if r.seq == 77),
        "expected the reply to carry round 77, got {sent:?}"
    );
}
