//! Group commit and backpressure.

use super::*;

// ---- group commit -------------------------------------------------------

#[test]
fn a_batch_of_writes_shares_one_disk_sync_and_one_replication_round() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let syncs_before = cluster.persistence.wal_sync_count();
    let round_before = cluster.heartbeat_seq;

    let batch: Vec<ClientCommand> = (0..10)
        .map(|i| put_command(&format!("k{i}"), "v"))
        .collect();
    cluster.handle_client_commands(batch);

    assert_eq!(cluster.log.last_index(), 11, "no-op plus ten writes");
    assert_eq!(cluster.pending_commands.len(), 10);
    assert_eq!(
        cluster.persistence.wal_sync_count() - syncs_before,
        1,
        "ten writes must share a single fsync"
    );
    assert_eq!(
        cluster.heartbeat_seq - round_before,
        1,
        "and a single replication round"
    );
}

#[test]
fn a_batch_is_durable_before_it_is_replicated_or_acknowledged() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    drain(&mut outputs, 2);

    cluster.handle_client_commands((0..3).map(|i| put_command(&format!("k{i}"), "v")).collect());

    // Everything the leader appended is already on disk by the time the
    // replication messages exist.
    let on_disk = Wal::replay(dir.wal_path()).unwrap();
    assert_eq!(on_disk.len(), 4, "no-op plus three writes");
    let sent = drain(&mut outputs, 2);
    let carried: Vec<Vec<u64>> = sent
        .iter()
        .filter_map(|m| match m {
            RpcMessage::AppendEntries(r) => Some(r.entries.iter().map(|e| e.index).collect()),
            _ => None,
        })
        .collect();
    assert_eq!(
        carried,
        vec![vec![2, 3, 4]],
        "one message carries the whole batch, and not the no-op it was already sent"
    );
}

#[test]
fn a_follower_stores_a_whole_batch_of_entries_with_one_sync() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    let syncs_before = cluster.persistence.wal_sync_count();

    let entries: Vec<LogEntry> = (1..=8).map(|i| entry(1, i, "x")).collect();
    cluster.handle_rpc(2, append_request(1, 2, 0, 0, entries));

    assert_eq!(cluster.log.last_index(), 8);
    assert_eq!(cluster.persistence.wal_sync_count() - syncs_before, 1);
    assert_eq!(Wal::replay(dir.wal_path()).unwrap().len(), 8);
}

#[test]
fn a_batch_sent_to_a_follower_replies_with_the_replicated_index() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let entries: Vec<LogEntry> = (1..=5).map(|i| entry(1, i, "x")).collect();

    cluster.handle_rpc(2, append_request(1, 2, 0, 0, entries));

    let sent = drain(&mut outputs, 2);
    assert!(
        matches!(&sent[..], [RpcMessage::AppendEntriesResponse(r)] if r.success && r.match_index == 5),
        "got {sent:?}"
    );
}

#[test]
fn writes_to_a_follower_are_redirected_without_touching_the_disk() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    let syncs_before = cluster.persistence.wal_sync_count();
    let (first, mut first_rx) = put_command_with_receiver("a", "1");
    let (second, mut second_rx) = put_command_with_receiver("b", "2");

    cluster.handle_client_commands(vec![first, second]);

    assert!(matches!(
        first_rx.try_recv(),
        Ok(ClientCommandResult::NotLeader { .. })
    ));
    assert!(matches!(
        second_rx.try_recv(),
        Ok(ClientCommandResult::NotLeader { .. })
    ));
    assert_eq!(cluster.persistence.wal_sync_count(), syncs_before);
}

#[test]
fn a_batch_collects_what_is_already_queued_up_to_the_limit() {
    let (tx, mut rx) = mpsc::channel(32);
    for i in 1..=10u32 {
        tx.try_send(i).unwrap();
    }

    let batch = collect_batch(0u32, &mut rx, 4);

    assert_eq!(
        batch,
        vec![0, 1, 2, 3],
        "capped at the batch limit, in arrival order"
    );
    assert_eq!(
        rx.try_recv().unwrap(),
        4,
        "the rest stays queued for the next batch"
    );
}

#[test]
fn a_lone_request_is_never_held_back_waiting_for_company() {
    let (_tx, mut rx) = mpsc::channel::<u32>(8);
    let batch = collect_batch(7u32, &mut rx, 128);
    assert_eq!(batch, vec![7], "an idle node adds no latency");
}

#[test]
fn queued_reads_in_one_batch_share_one_heartbeat_round() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let round_before = cluster.heartbeat_seq;

    let (queries, replies): (Vec<_>, Vec<_>) = (0..5).map(|i| read_query(&format!("k{i}"))).unzip();
    cluster.handle_client_queries(queries);

    assert_eq!(
        cluster.heartbeat_seq - round_before,
        1,
        "one round for five reads"
    );
    assert_eq!(cluster.pending_reads.len(), 5);

    cluster.handle_rpc(2, append_ack(1, cluster.heartbeat_seq, true, 1));
    cluster.complete_ready_reads();
    for mut reply in replies {
        assert!(matches!(reply.try_recv(), Ok(QueryResult::Value(None))));
    }
}

// ---- backpressure -------------------------------------------------------

fn small_limits(capacity: usize) -> Limits {
    Limits {
        channel_capacity: capacity,
        max_batch: 128,
        ..Limits::default()
    }
}

#[test]
fn writes_beyond_the_in_flight_limit_are_turned_away_immediately() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_limits(dir.path(), &[2, 3], small_limits(3));
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let mut replies = Vec::new();
    let mut batch = Vec::new();
    for i in 0..5 {
        let (cmd, rx) = put_command_with_receiver(&format!("k{i}"), "v");
        batch.push(cmd);
        replies.push(rx);
    }
    let log_before = cluster.log.last_index();
    cluster.handle_client_commands(batch);

    assert_eq!(cluster.pending_commands.len(), 3, "only 3 are held");
    assert_eq!(
        cluster.log.last_index() - log_before,
        3,
        "and only 3 reached the log"
    );
    for (i, mut reply) in replies.into_iter().enumerate() {
        if i < 3 {
            assert!(
                reply.try_recv().is_err(),
                "write {i} is accepted and waiting"
            );
        } else {
            assert!(
                matches!(reply.try_recv(), Ok(ClientCommandResult::Overloaded)),
                "write {i} must be refused at once, not queued"
            );
        }
    }
}

#[test]
fn a_refused_write_leaves_nothing_behind_in_the_log() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_limits(dir.path(), &[2, 3], small_limits(1));
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    cluster.handle_client_command(put_command("accepted", "1"));
    let log_before = cluster.log.last_index();
    let syncs_before = cluster.persistence.wal_sync_count();

    let (cmd, mut reply) = put_command_with_receiver("refused", "2");
    cluster.handle_client_command(cmd);

    assert!(matches!(
        reply.try_recv(),
        Ok(ClientCommandResult::Overloaded)
    ));
    assert_eq!(cluster.log.last_index(), log_before, "nothing was logged");
    assert_eq!(
        cluster.persistence.wal_sync_count(),
        syncs_before,
        "and nothing was synced"
    );
}

#[test]
fn capacity_frees_up_as_writes_complete() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_limits(dir.path(), &[], small_limits(2));
    cluster.begin_election(); // single node: writes commit immediately

    for round in 0..6 {
        let (cmd, mut reply) = put_command_with_receiver(&format!("k{round}"), "v");
        cluster.handle_client_command(cmd);
        cluster.apply_committed_entries();
        assert!(
            matches!(reply.try_recv(), Ok(ClientCommandResult::Applied(_))),
            "round {round}: finished writes must not count against the limit"
        );
    }
    assert!(cluster.pending_commands.is_empty());
}

#[test]
fn reads_beyond_the_in_flight_limit_are_turned_away_immediately() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_limits(dir.path(), &[2, 3], small_limits(2));
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    let (queries, replies): (Vec<_>, Vec<_>) = (0..4).map(|i| read_query(&format!("k{i}"))).unzip();
    cluster.handle_client_queries(queries);

    assert_eq!(cluster.pending_reads.len(), 2);
    let refused = replies
        .into_iter()
        .filter_map(|mut r| r.try_recv().ok())
        .filter(|r| matches!(r, QueryResult::Overloaded))
        .count();
    assert_eq!(refused, 2);
}

#[test]
fn a_full_peer_queue_drops_messages_instead_of_blocking_the_node() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_with_limits(dir.path(), &[2, 3], small_limits(2));
    cluster.persistent.current_term = 1;

    // Nobody reads node 2's queue, so it holds 2 messages and the rest do not fit.
    for _ in 0..5 {
        cluster.send_to(2, pre_vote_request(1, 1));
    }

    assert_eq!(cluster.dropped_messages, 3, "5 sent, 2 queued, 3 dropped");
    assert_eq!(drain(&mut outputs, 2).len(), 2);
    // Node 3's queue is unaffected by node 2 being slow.
    cluster.send_to(3, pre_vote_request(1, 1));
    assert_eq!(drain(&mut outputs, 3).len(), 1);
}

#[test]
fn a_leader_whose_followers_cannot_keep_up_still_makes_progress_locally() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_limits(dir.path(), &[2, 3], small_limits(1));
    cluster.persistent.current_term = 1;
    cluster.become_leader();

    // Far more broadcasts than either peer queue can hold.
    for _ in 0..50 {
        cluster.broadcast_append_entries();
    }

    assert!(cluster.dropped_messages > 0, "excess messages were dropped");
    assert_eq!(
        cluster.volatile.role,
        Role::Leader,
        "the node itself was never stalled"
    );
}

#[test]
fn dropped_messages_and_disk_syncs_are_reported_in_the_snapshot() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_with_limits(dir.path(), &[2, 3], small_limits(1));
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    for _ in 0..5 {
        cluster.broadcast_append_entries();
    }
    let mut snapshot_rx = cluster.snapshot_tx.subscribe();
    cluster.publish_snapshot();

    let snapshot = snapshot_rx.borrow_and_update().clone();
    assert!(snapshot.dropped_messages > 0);
    assert!(snapshot.wal_syncs >= 1, "the leader's no-op was synced");
}
