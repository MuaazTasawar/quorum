//! Core behaviour, durable hard state and the request lifecycle.

use super::*;

// ---- existing behaviour -------------------------------------------------

#[test]
fn single_node_cluster_becomes_leader_on_election() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    assert_eq!(cluster.volatile.role, Role::Follower);
    cluster.begin_election();
    assert_eq!(cluster.volatile.role, Role::Leader);
}

#[tokio::test]
async fn client_command_rejected_when_not_leader() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    let (respond_to, receiver) = oneshot::channel();
    cluster.handle_client_command(ClientCommand {
        command: Command::Put {
            key: "k".into(),
            value: b"v".to_vec(),
        },
        respond_to,
    });
    let result = receiver.await.unwrap();
    assert!(matches!(result, ClientCommandResult::NotLeader { .. }));
}

#[tokio::test]
async fn leader_appends_client_command_to_log() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    cluster.begin_election();
    assert_eq!(cluster.volatile.role, Role::Leader);

    // become_leader() appends a no-op at index 1 (Raft section 8) before
    // any client command can land - so the client command below is
    // expected at index 2, not 1.
    assert_eq!(cluster.log.last_index(), 1);

    let (respond_to, _receiver) = oneshot::channel();
    cluster.handle_client_command(ClientCommand {
        command: Command::Put {
            key: "k".into(),
            value: b"v".to_vec(),
        },
        respond_to,
    });
    assert_eq!(cluster.log.last_index(), 2);
}

#[tokio::test]
async fn query_rejected_when_not_leader() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    let (respond_to, receiver) = oneshot::channel();
    cluster.handle_client_query(ClientQuery {
        read: Read::Key("k".into()),
        respond_to,
    });
    let result = receiver.await.unwrap();
    assert!(matches!(result, QueryResult::NotLeader { .. }));
}

#[tokio::test]
async fn leader_answers_query_from_applied_state() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    cluster.begin_election();

    // Directly apply, bypassing the full commit pipeline - this test is
    // only checking the query path reads from kv_store correctly, not
    // re-testing commit/apply (already covered by raft-core's own tests).
    cluster.kv_store.apply(&Command::Put {
        key: "k".into(),
        value: b"v".to_vec(),
    });

    let (respond_to, receiver) = oneshot::channel();
    cluster.handle_client_query(ClientQuery {
        read: Read::Key("k".into()),
        respond_to,
    });
    // A read is parked until leadership is proven. A single node needs no peers
    // to prove it, so the end-of-pass steps the event loop runs are enough.
    cluster.apply_committed_entries();
    cluster.complete_ready_reads();
    let result = receiver.await.unwrap();
    assert!(matches!(result, QueryResult::Value(Some(v)) if v == b"v".to_vec()));
}

#[test]
fn follower_wal_mirrors_truncation_after_conflicting_append() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);

    // Term-1 leader replicates entries 1 and 2.
    cluster.handle_rpc(
        2,
        append_request(1, 2, 0, 0, vec![entry(1, 1, "a"), entry(1, 2, "b")]),
    );
    // A term-2 leader disagrees about entry 2.
    cluster.handle_rpc(3, append_request(2, 3, 1, 1, vec![entry(2, 2, "c")]));

    assert_eq!(cluster.log.last_index(), 2);
    assert_eq!(cluster.log.term_at(2), Some(2));

    // What a restart would recover must equal the in-memory log.
    let on_disk = Wal::replay(dir.wal_path()).unwrap();
    assert_eq!(on_disk.len(), 2);
    assert_eq!(on_disk[0], entry(1, 1, "a"));
    assert_eq!(on_disk[1], entry(2, 2, "c"));
}

#[test]
fn duplicate_append_entries_does_not_duplicate_wal_records() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);

    let request = append_request(1, 2, 0, 0, vec![entry(1, 1, "a")]);
    cluster.handle_rpc(2, request.clone());
    cluster.handle_rpc(2, request);

    assert_eq!(cluster.log.last_index(), 1);
    assert_eq!(Wal::replay(dir.wal_path()).unwrap().len(), 1);
}

#[test]
fn follower_learns_leader_hint_even_when_its_log_does_not_match() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    // prev_log_index 5 can't match our empty log, so this is rejected...
    cluster.handle_rpc(2, append_request(1, 2, 5, 1, vec![]));
    // ...but it still came from the legitimate leader of term 1.
    assert_eq!(cluster.known_leader, Some(2));
}

#[test]
fn leader_commit_uses_follower_reported_match_index_not_its_own_log_tail() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // no-op at index 1
    cluster.handle_client_command(put_command("a", "1")); // index 2
    cluster.handle_client_command(put_command("b", "2")); // index 3
    assert_eq!(cluster.log.last_index(), 3);

    // Follower 2 acknowledges only index 1, even though the leader's log
    // has already grown to 3 since that request was sent.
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

    assert_eq!(cluster.leader_state.match_index.get(&2), Some(&1));
    assert_eq!(
        cluster.volatile.commit_index, 1,
        "indices 2 and 3 are on only one node and must not be committed"
    );
}

#[test]
fn leader_ignores_append_response_from_an_earlier_term() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 2;
    cluster.become_leader();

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

    assert_eq!(cluster.leader_state.match_index.get(&2), Some(&0));
}

// ---- durable hard state -------------------------------------------------

#[test]
fn restarted_node_remembers_its_vote_and_refuses_a_second_one_in_that_term() {
    let dir = TestDir::new();

    // First life: grant node 2 a vote in term 5, then "crash".
    {
        let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
        cluster.handle_rpc(2, vote_request(5, 2));
        assert!(vote_reply(&mut outputs, 2).vote_granted);
    }

    // Second life, same storage directory.
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(
        cluster.persistent.current_term, 5,
        "term must survive the restart"
    );
    assert_eq!(
        cluster.persistent.voted_for,
        Some(2),
        "vote must survive the restart"
    );

    // Node 3 now asks for a vote in the same term. Without a persisted vote
    // this restarted node would grant it: two votes in one term.
    cluster.handle_rpc(3, vote_request(5, 3));
    assert!(
        !vote_reply(&mut outputs, 3).vote_granted,
        "must not vote twice in term 5 just because the process restarted"
    );
}

#[test]
fn a_term_learned_from_a_leader_survives_a_restart() {
    let dir = TestDir::new();
    {
        let mut cluster = build_cluster(&dir, &[]);
        cluster.handle_rpc(2, append_request(3, 2, 0, 0, vec![]));
        assert_eq!(cluster.persistent.current_term, 3);
    }
    let cluster = build_cluster(&dir, &[]);
    assert_eq!(cluster.persistent.current_term, 3);
}

#[test]
fn a_candidates_own_vote_is_durable_before_it_asks_anyone_else() {
    let dir = TestDir::new();
    {
        let mut cluster = build_cluster(&dir, &[2, 3]);
        cluster.begin_election();
        assert_eq!(cluster.persistent.current_term, 1);
        assert_eq!(cluster.persistent.voted_for, Some(1));
    }
    let cluster = build_cluster(&dir, &[2, 3]);
    assert_eq!(cluster.persistent.current_term, 1);
    assert_eq!(
        cluster.persistent.voted_for,
        Some(1),
        "must remember it voted for itself"
    );
}

#[test]
fn stepping_down_to_a_higher_term_is_durable() {
    let dir = TestDir::new();
    {
        let mut cluster = build_cluster(&dir, &[2, 3]);
        cluster.persistent.current_term = 1;
        cluster.become_leader();
        cluster.handle_rpc(
            2,
            RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
                term: 4,
                success: false,
                conflict_index: None,
                match_index: 0,
                seq: 0,
            }),
        );
        assert_eq!(cluster.volatile.role, Role::Follower);
    }
    let cluster = build_cluster(&dir, &[2, 3]);
    assert_eq!(cluster.persistent.current_term, 4);
    assert_eq!(cluster.persistent.voted_for, None);
}

#[test]
fn restart_recovers_the_replicated_log() {
    let dir = TestDir::new();
    {
        let mut cluster = build_cluster(&dir, &[]);
        cluster.handle_rpc(
            2,
            append_request(1, 2, 0, 0, vec![entry(1, 1, "a"), entry(1, 2, "b")]),
        );
    }
    let cluster = build_cluster(&dir, &[]);
    assert_eq!(cluster.log.last_index(), 2);
    assert_eq!(cluster.log.term_at(2), Some(1));
}

// ---- request lifecycle --------------------------------------------------

#[test]
fn losing_leadership_fails_every_write_that_was_waiting() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let (first, mut first_rx) = put_command_with_receiver("a", "1");
    let (second, mut second_rx) = put_command_with_receiver("b", "2");
    cluster.handle_client_command(first);
    cluster.handle_client_command(second);
    // Nothing is committed (no follower has answered), so both are waiting.
    assert!(first_rx.try_recv().is_err());
    assert!(second_rx.try_recv().is_err());

    // A response from a newer term deposes this leader.
    cluster.handle_rpc(2, higher_term_response(7));

    assert_eq!(cluster.volatile.role, Role::Follower);
    assert!(matches!(
        first_rx.try_recv(),
        Ok(ClientCommandResult::LeadershipLost)
    ));
    assert!(matches!(
        second_rx.try_recv(),
        Ok(ClientCommandResult::LeadershipLost)
    ));
    assert!(cluster.pending_commands.is_empty());
}

#[test]
fn a_vote_request_from_a_newer_term_also_fails_waiting_writes() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let (command, mut receiver) = put_command_with_receiver("a", "1");
    cluster.handle_client_command(command);

    // Leadership is lost inside the vote handler, not via step_down().
    cluster.handle_rpc(3, vote_request(9, 3));

    assert_eq!(cluster.volatile.role, Role::Follower);
    assert!(matches!(
        receiver.try_recv(),
        Ok(ClientCommandResult::LeadershipLost)
    ));
}

#[test]
fn an_append_from_a_newer_leader_also_fails_waiting_writes() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let (command, mut receiver) = put_command_with_receiver("a", "1");
    cluster.handle_client_command(command);

    cluster.handle_rpc(2, append_request(5, 2, 0, 0, vec![]));

    assert_eq!(cluster.volatile.role, Role::Follower);
    assert!(matches!(
        receiver.try_recv(),
        Ok(ClientCommandResult::LeadershipLost)
    ));
}

#[test]
fn writes_keep_waiting_while_leadership_is_intact() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let (command, mut receiver) = put_command_with_receiver("a", "1");
    cluster.handle_client_command(command);

    // A same-term response that does not carry the entry changes nothing.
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

    assert_eq!(cluster.volatile.role, Role::Leader);
    assert!(receiver.try_recv().is_err(), "still waiting, not failed");
    assert_eq!(cluster.pending_commands.len(), 1);
}

#[test]
fn abandoned_requests_are_pruned_but_live_ones_are_kept() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let (abandoned, abandoned_rx) = put_command_with_receiver("a", "1");
    let (live, _live_rx) = put_command_with_receiver("b", "2");
    cluster.handle_client_command(abandoned);
    cluster.handle_client_command(live);
    assert_eq!(cluster.pending_commands.len(), 2);

    // The first caller gives up (e.g. its HTTP request timed out).
    drop(abandoned_rx);
    cluster.prune_abandoned_requests();

    assert_eq!(cluster.pending_commands.len(), 1);
    // The entry itself is still in the log: only the reply slot was released.
    assert_eq!(cluster.log.last_index(), 3);
}

/// Skipping it would leave this node with other data than the rest of the cluster.
#[test]
fn a_committed_command_this_build_cannot_read_halts_the_node_with_the_entry_kept() {
    let dir = TestDir::new();
    let unknown = LogEntry {
        term: 1,
        index: 2,
        command: vec![0xFF; 8],
    };
    let halted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut cluster = build_cluster(&dir, &[2, 3]);
        let entries = vec![entry(1, 1, "a"), unknown.clone(), entry(1, 3, "c")];
        cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 1));
        cluster.apply_committed_entries();
        assert_eq!(cluster.volatile.last_applied, 1);
        // Not yet committed, so it may still be replaced: no reason to stop.
        cluster.handle_rpc(2, append_request_committing(1, 2, 3, 1, Vec::new(), 3));
        cluster.apply_committed_entries();
    }));
    let reason = halted.unwrap_err();
    let reason = reason.downcast_ref::<String>().unwrap();
    assert!(reason.contains("committed command at index 2"), "{reason}");

    let recovered = Persistence::open(dir.path()).unwrap();
    assert_eq!(recovered.entries.len(), 3);
    assert_eq!(recovered.entries[1], unknown);
}
