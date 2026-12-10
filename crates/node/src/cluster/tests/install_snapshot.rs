//! Sending and receiving snapshots (InstallSnapshot).

use super::membership::*;
use super::snapshots::*;
use super::*;

// ---- InstallSnapshot ------------------------------------------------------------

fn install_requests(messages: Vec<RpcMessage>) -> Vec<InstallSnapshotRequest> {
    messages
        .into_iter()
        .filter_map(|m| match m {
            RpcMessage::InstallSnapshot(r) => Some(r),
            _ => None,
        })
        .collect()
}

fn install_responses(outputs: &mut Outputs, peer: NodeId) -> Vec<InstallSnapshotResponse> {
    drain(outputs, peer)
        .into_iter()
        .filter_map(|m| match m {
            RpcMessage::InstallSnapshotResponse(r) => Some(r),
            _ => None,
        })
        .collect()
}

fn install_answer(
    term: Term,
    next_offset: u64,
    installed: bool,
    last_included_index: u64,
) -> RpcMessage {
    RpcMessage::InstallSnapshotResponse(InstallSnapshotResponse {
        term,
        next_offset,
        installed,
        last_included_index,
        seq: 1,
    })
}

/// The bytes of a snapshot file at `index` (term `snap_term`) whose state holds
/// `keys` and whose membership is `members`.
fn snapshot_bytes(
    index: u64,
    snap_term: Term,
    members: &[(NodeId, &str)],
    keys: &[(&str, &str)],
) -> Vec<u8> {
    let mut state = KvStore::new();
    for (key, value) in keys {
        state.apply(&Command::Put {
            key: key.to_string(),
            value: value.as_bytes().to_vec(),
        });
    }
    let membership = Membership::new(members.iter().map(|(id, addr)| (*id, addr.to_string())));
    storage::encode_snapshot(
        &storage::SnapshotMetadata {
            last_included_index: index,
            last_included_term: snap_term,
            membership,
        },
        &state,
    )
    .unwrap()
}

fn chunk_from_leader(
    term: Term,
    index: u64,
    snap_term: Term,
    offset: u64,
    total: u64,
    data: &[u8],
    done: bool,
) -> RpcMessage {
    RpcMessage::InstallSnapshot(InstallSnapshotRequest {
        term,
        leader_id: 2,
        last_included_index: index,
        last_included_term: snap_term,
        offset,
        total_len: total,
        data: data.to_vec(),
        done,
        seq: 1,
    })
}

/// Sends `bytes` to the cluster from leader 2 in pieces of `chunk` bytes, following
/// the follower's answers like a real leader would, and returns every answer.
fn send_snapshot(
    cluster: &mut Cluster,
    outputs: &mut Outputs,
    bytes: &[u8],
    index: u64,
    snap_term: Term,
    chunk: usize,
) -> Vec<InstallSnapshotResponse> {
    let total = bytes.len() as u64;
    let mut answers = Vec::new();
    let mut offset = 0usize;
    loop {
        let end = (offset + chunk).min(bytes.len());
        cluster.handle_rpc(
            2,
            chunk_from_leader(
                1,
                index,
                snap_term,
                offset as u64,
                total,
                &bytes[offset..end],
                end == bytes.len(),
            ),
        );
        let responses = install_responses(outputs, 2);
        let last = responses.last().cloned().expect("every chunk is answered");
        answers.extend(responses);
        if last.installed || end == bytes.len() {
            return answers;
        }
        offset = last.next_offset as usize;
    }
}

#[test]
fn a_peer_behind_the_start_of_the_log_is_sent_the_snapshot_not_entries() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    drain(&mut outputs, 2);
    drain(&mut outputs, 3);

    // Node 3 needs entry 4, which only the snapshot still holds.
    cluster.leader_state.next_index.insert(3, 4);
    cluster.broadcast_append_entries();

    assert!(
        drain(&mut outputs, 2)
            .iter()
            .any(|m| matches!(m, RpcMessage::AppendEntries(_))),
        "the caught-up peer is still sent entries"
    );
    let sent = drain(&mut outputs, 3);
    assert!(
        !sent
            .iter()
            .any(|m| matches!(m, RpcMessage::AppendEntries(_))),
        "and nothing with a gap in front of it goes to the lagging one"
    );
    let chunks = install_requests(sent);
    assert_eq!(chunks.len(), 1);
    let file = std::fs::read(dir.path().join(storage::SNAPSHOT_FILE)).unwrap();
    let chunk = &chunks[0];
    assert_eq!(
        (chunk.last_included_index, chunk.last_included_term),
        (5, 1)
    );
    assert_eq!((chunk.term, chunk.leader_id, chunk.offset), (2, 1, 0));
    assert_eq!(chunk.total_len, file.len() as u64);
    assert_eq!(chunk.data, file, "the snapshot file itself, byte for byte");
    assert!(chunk.done);

    // A peer exactly at the snapshot point can still be served entries.
    cluster.leader_state.next_index.insert(3, 6);
    cluster.broadcast_append_entries();
    assert!(drain(&mut outputs, 3)
        .iter()
        .any(|m| matches!(m, RpcMessage::AppendEntries(_))));
}

#[test]
fn a_snapshot_is_sent_piece_by_piece_and_resumes_where_the_follower_is() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_chunk_bytes = 16;
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    cluster.leader_state.next_index.insert(3, 4);
    drain(&mut outputs, 3);
    cluster.broadcast_append_entries();
    let first = install_requests(drain(&mut outputs, 3));
    assert_eq!(
        (first[0].offset, first[0].data.len(), first[0].done),
        (0, 16, false)
    );

    // The follower took it: the next piece goes out at once.
    cluster.handle_rpc(3, install_answer(2, 16, false, 5));
    let next = install_requests(drain(&mut outputs, 3));
    assert_eq!((next.len(), next[0].offset), (1, 16));

    // The same answer again (to a duplicate) must not send anything more.
    cluster.handle_rpc(3, install_answer(2, 16, false, 5));
    assert!(
        drain(&mut outputs, 3).is_empty(),
        "duplicates must not multiply the traffic"
    );

    // A lost piece is simply sent again on the next heartbeat tick.
    cluster.broadcast_append_entries();
    let again = install_requests(drain(&mut outputs, 3));
    assert_eq!((again.len(), again[0].offset), (1, 16));

    // A follower that lost its progress sends the transfer back to the start.
    cluster.handle_rpc(3, install_answer(2, 0, false, 5));
    let restart = install_requests(drain(&mut outputs, 3));
    assert_eq!(restart[0].offset, 0);
}

#[test]
fn once_the_follower_has_installed_it_replication_resumes_after_the_snapshot() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    cluster.leader_state.next_index.insert(3, 4);
    drain(&mut outputs, 3);
    cluster.broadcast_append_entries();
    drain(&mut outputs, 3);
    assert!(cluster.snapshot_sends.contains_key(&3));

    cluster.handle_rpc(3, install_answer(2, 999, true, 5));

    assert_eq!(cluster.leader_state.match_index[&3], 5);
    assert_eq!(cluster.leader_state.next_index[&3], 6);
    assert!(cluster.snapshot_sends.is_empty(), "the transfer is over");
    assert!(cluster.snapshot_cache.is_none() || cluster.snapshot_sends.is_empty());
    let sent = drain(&mut outputs, 3);
    match sent.iter().find_map(|m| match m {
        RpcMessage::AppendEntries(r) => Some(r.clone()),
        _ => None,
    }) {
        Some(request) => {
            assert_eq!(request.prev_log_index, 5);
            assert_eq!(request.entries.first().map(|e| e.index), Some(6));
        }
        None => panic!("expected entries to follow straight away, got {sent:?}"),
    }
}

#[test]
fn an_answer_about_a_different_snapshot_is_ignored() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_chunk_bytes = 16;
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    cluster.leader_state.next_index.insert(3, 4);
    cluster.broadcast_append_entries();
    drain(&mut outputs, 3);

    cluster.handle_rpc(3, install_answer(2, 9999, true, 3)); // some older transfer
    assert_eq!(cluster.snapshot_sends[&3].offset(), 0);
    assert_eq!(
        cluster
            .leader_state
            .match_index
            .get(&3)
            .copied()
            .unwrap_or(0),
        0
    );
}

#[test]
fn losing_leadership_abandons_every_transfer() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    cluster.leader_state.next_index.insert(3, 4);
    cluster.broadcast_append_entries();
    assert!(!cluster.snapshot_sends.is_empty());

    cluster.handle_rpc(2, higher_term_response(9));
    assert!(cluster.snapshot_sends.is_empty());
    assert!(cluster.snapshot_cache.is_none());
}

#[test]
fn a_node_can_be_added_after_the_log_was_compacted_and_is_caught_up_by_snapshot() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, connections) = make_cluster_recording(dir.path(), &[]);
    cluster.config.snapshot_threshold = 2;
    cluster.begin_election();
    settle(&mut cluster);
    for _ in 0..3 {
        let (put, _rx) = put_command_with_receiver("k", "v");
        cluster.handle_client_command(put);
        settle(&mut cluster);
    }
    let compacted_to = cluster.log.base_index();
    assert!(
        compacted_to > 0,
        "a lone node trims as soon as it has a snapshot"
    );

    // No longer refused.
    let mut receiver = request_change(&mut cluster, add(2));
    assert!(
        cluster.learners.contains_key(&2),
        "the new node is taken on as a learner"
    );
    assert!(
        receiver.try_recv().is_err(),
        "and the request is still in progress"
    );

    // It starts empty, so it rejects the first entries it is sent...
    let term = cluster.persistent.current_term;
    cluster.handle_rpc(
        2,
        RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
            term,
            success: false,
            conflict_index: Some(0),
            match_index: 0,
            seq: cluster.heartbeat_seq,
        }),
    );
    // ...so the snapshot is what it is sent.
    cluster.broadcast_append_entries();
    let chunks = install_requests(drain_connection(&connections, 2));
    assert!(!chunks.is_empty(), "the learner is sent the snapshot");
    assert_eq!(
        chunks[0].last_included_index,
        cluster.persistence.snapshot_base()
    );

    // It installs it, catches up on what follows, and is admitted.
    cluster.handle_rpc(
        2,
        install_answer(term, 1, true, chunks[0].last_included_index),
    );
    settle(&mut cluster);
    let last = cluster.log.last_index();
    ack(&mut cluster, 2, last);
    assert_eq!(
        members(&cluster),
        vec![1, 2],
        "promoted once it had caught up"
    );
    assert!(config_entry_commands(&cluster)
        .iter()
        .any(|c| matches!(c, Command::AddNode { id: 2, .. })));
}

#[test]
fn a_snapshot_arrives_in_chunks_and_is_installed_once_complete() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs, connections) = make_cluster_recording(dir.path(), &[2, 3]);
    let bytes = snapshot_bytes(
        9,
        1,
        &[(1, ""), (2, ""), (3, ""), (4, "node4:7000")],
        &[("alpha", "1"), ("beta", "2")],
    );
    let answers = send_snapshot(&mut cluster, &mut outputs, &bytes, 9, 1, 25);

    let (last, earlier) = answers.split_last().unwrap();
    assert!(
        earlier.iter().all(|a| !a.installed),
        "not installed before the last piece"
    );
    assert!(earlier
        .windows(2)
        .all(|w| w[1].next_offset > w[0].next_offset));
    assert!(last.installed);
    assert_eq!(cluster.kv_store.get("alpha"), Some(&b"1".to_vec()));
    assert_eq!(cluster.kv_store.get("beta"), Some(&b"2".to_vec()));
    assert_eq!((cluster.log.base_index(), cluster.log.last_index()), (9, 9));
    assert_eq!(
        (cluster.volatile.commit_index, cluster.volatile.last_applied),
        (9, 9)
    );
    assert_eq!(
        members(&cluster),
        vec![1, 2, 3, 4],
        "membership comes with the snapshot"
    );
    assert!(
        connections.lock().unwrap().contains_key(&4),
        "and node 4 is dialled"
    );
    assert_eq!(cluster.persistence.snapshot_base(), 9);
    assert_eq!(cluster.snapshots_installed, 1);
    assert!(cluster.incoming_snapshot.is_none());

    // It is durable: a restart comes back to the same place.
    drop(cluster);
    let (restarted, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(restarted.volatile.last_applied, 9);
    assert_eq!(restarted.kv_store.get("alpha"), Some(&b"1".to_vec()));
    assert_eq!(members(&restarted), vec![1, 2, 3, 4]);
    assert_eq!(
        std::fs::read(dir.path().join(storage::SNAPSHOT_FILE)).unwrap(),
        bytes
    );
}

#[test]
fn a_log_that_already_holds_the_snapshots_last_entry_keeps_what_follows_it() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let entries: Vec<LogEntry> = (1..=8).map(|i| put_log_entry(i, 1)).collect();
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 0));
    drain(&mut outputs, 2);

    let bytes = snapshot_bytes(
        5,
        1,
        &[(1, ""), (2, ""), (3, "")],
        &[("from-snapshot", "yes")],
    );
    let answers = send_snapshot(&mut cluster, &mut outputs, &bytes, 5, 1, 10_000);

    assert!(answers.last().unwrap().installed);
    assert_eq!(
        (cluster.log.base_index(), cluster.log.last_index()),
        (5, 8),
        "6..=8 are kept"
    );
    assert_eq!(cluster.volatile.commit_index, 5);
    assert!(
        cluster.kv_store.get("from-snapshot").is_some(),
        "state is the snapshot's"
    );
    assert!(
        cluster.kv_store.get("k6").is_none(),
        "entries after it are not applied yet"
    );
    assert_eq!(wal_indices(dir.path()), vec![6, 7, 8]);
}

#[test]
fn a_log_that_disagrees_with_the_snapshot_is_discarded() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let entries: Vec<LogEntry> = (1..=8).map(|i| put_log_entry(i, 1)).collect();
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 0));
    drain(&mut outputs, 2);

    // The snapshot says entry 5 was written in term 2; ours was term 1.
    let bytes = snapshot_bytes(
        5,
        2,
        &[(1, ""), (2, ""), (3, "")],
        &[("from-snapshot", "yes")],
    );
    let answers = send_snapshot(&mut cluster, &mut outputs, &bytes, 5, 2, 10_000);

    assert!(answers.last().unwrap().installed);
    assert_eq!(
        (cluster.log.base_index(), cluster.log.last_index()),
        (5, 5),
        "nothing after it"
    );
    assert!(wal_indices(dir.path()).is_empty());
    assert!(
        cluster.kv_store.get("k1").is_none(),
        "the old state is gone"
    );
}

#[test]
fn a_snapshot_the_node_already_has_everything_in_is_acknowledged_and_ignored() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    follower_applies(&mut cluster, 1, 7);
    drain(&mut outputs, 2);

    let bytes = snapshot_bytes(5, 1, &[(1, ""), (2, ""), (3, "")], &[("old", "state")]);
    // In small pieces: the first one is enough to say "I have all of this", so the
    // leader does not waste the rest of the transfer.
    let answers = send_snapshot(&mut cluster, &mut outputs, &bytes, 5, 1, 10);

    assert_eq!(
        answers.len(),
        1,
        "the leader is told at the first piece, not the last"
    );
    assert!(
        answers[0].installed,
        "told it has everything, so the leader moves on"
    );
    assert!(
        cluster.kv_store.get("old").is_none(),
        "its own newer state is untouched"
    );
    assert!(cluster.kv_store.get("k7").is_some());
    assert_eq!(cluster.volatile.last_applied, 7);
    assert_eq!(cluster.snapshots_installed, 0);
}

#[test]
fn a_piece_that_skips_ahead_is_answered_with_where_to_continue() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let bytes = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "1")]);
    let total = bytes.len() as u64;
    cluster.handle_rpc(2, chunk_from_leader(1, 9, 1, 0, total, &bytes[..20], false));
    assert_eq!(install_responses(&mut outputs, 2)[0].next_offset, 20);

    cluster.handle_rpc(
        2,
        chunk_from_leader(1, 9, 1, 40, total, &bytes[40..50], false),
    );
    let answer = install_responses(&mut outputs, 2).remove(0);
    assert_eq!((answer.next_offset, answer.installed), (20, false));

    // And the same piece twice is stored once.
    cluster.handle_rpc(2, chunk_from_leader(1, 9, 1, 0, total, &bytes[..20], false));
    assert_eq!(install_responses(&mut outputs, 2)[0].next_offset, 20);
}

#[test]
fn a_piece_of_a_transfer_the_node_knows_nothing_about_restarts_it() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let bytes = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "1")]);
    // The node restarted mid-transfer: it receives piece two with no piece one.
    cluster.handle_rpc(
        2,
        chunk_from_leader(1, 9, 1, 30, bytes.len() as u64, &bytes[30..], true),
    );
    let answer = install_responses(&mut outputs, 2).remove(0);
    assert_eq!((answer.next_offset, answer.installed), (0, false));
    assert!(cluster.kv_store.is_empty());
}

#[test]
fn a_corrupted_snapshot_is_not_installed() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let mut bytes = snapshot_bytes(
        9,
        1,
        &[(1, ""), (2, ""), (3, "")],
        &[("a", "1"), ("b", "2")],
    );
    let middle = bytes.len() - 3;
    bytes[middle] ^= 0xFF;
    let answers = send_snapshot(&mut cluster, &mut outputs, &bytes, 9, 1, 30);

    let last = answers.last().unwrap();
    assert!(!last.installed);
    assert_eq!(last.next_offset, 0, "and the leader is told to start over");
    assert!(cluster.kv_store.is_empty());
    assert_eq!(
        (cluster.log.base_index(), cluster.volatile.last_applied),
        (0, 0)
    );
    assert_eq!(cluster.persistence.snapshot_base(), 0);
    assert!(
        !dir.path().join(storage::SNAPSHOT_FILE).exists(),
        "nothing was written"
    );
}

#[test]
fn a_snapshot_that_is_not_the_one_announced_is_not_installed() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let bytes = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "1")]);
    // The leader claims index 12; the bytes are index 9.
    let answers = send_snapshot(&mut cluster, &mut outputs, &bytes, 12, 1, 10_000);
    assert!(!answers.last().unwrap().installed);
    assert!(cluster.kv_store.is_empty());
    assert_eq!(cluster.persistence.snapshot_base(), 0);
}

#[test]
fn a_snapshot_from_a_stale_leader_is_refused_and_it_is_told_our_term() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 3;
    let bytes = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "1")]);
    cluster.handle_rpc(
        2,
        chunk_from_leader(1, 9, 1, 0, bytes.len() as u64, &bytes, true),
    );
    let answer = install_responses(&mut outputs, 2).remove(0);
    assert_eq!((answer.term, answer.installed), (3, false));
    assert!(cluster.kv_store.is_empty());
    assert_eq!(cluster.known_leader, None, "a stale leader is not adopted");
}

#[test]
fn each_piece_counts_as_hearing_from_the_leader() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    forget_leader_contact(&mut cluster);
    let bytes = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "1")]);
    cluster.handle_rpc(
        2,
        chunk_from_leader(4, 9, 1, 0, bytes.len() as u64, &bytes[..10], false),
    );
    drain(&mut outputs, 2);

    assert_eq!(cluster.known_leader, Some(2));
    assert_eq!(
        cluster.persistent.current_term, 4,
        "the leader's newer term is adopted"
    );
    assert!(cluster.volatile.last_heartbeat.elapsed() < Duration::from_millis(500));
    // So a pre-vote against that leader is denied while the transfer is going on.
    cluster.handle_rpc(3, pre_vote_request(5, 3));
    match drain(&mut outputs, 3).pop() {
        Some(RpcMessage::PreVoteResponse(resp)) => assert!(!resp.vote_granted),
        other => panic!("expected a pre-vote answer, got {other:?}"),
    }
}

#[test]
fn a_snapshot_announcing_an_absurd_size_is_refused() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.handle_rpc(
        2,
        chunk_from_leader(
            1,
            9,
            1,
            0,
            raft_core::MAX_SNAPSHOT_BYTES + 1,
            &[1, 2, 3],
            false,
        ),
    );
    let answer = install_responses(&mut outputs, 2).remove(0);
    assert_eq!((answer.next_offset, answer.installed), (0, false));
    assert!(cluster.incoming_snapshot.is_none());
}

#[test]
fn starting_over_abandons_what_was_half_received() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let first = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("old-leader", "1")]);
    let second = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("new-leader", "1")]);
    // Half of one snapshot arrives...
    cluster.handle_rpc(
        2,
        chunk_from_leader(1, 9, 1, 0, first.len() as u64, &first[..30], false),
    );
    drain(&mut outputs, 2);
    // ...then a transfer starts from the beginning (a different leader, say).
    let answers = send_snapshot(&mut cluster, &mut outputs, &second, 9, 1, 40);
    assert!(answers.last().unwrap().installed);
    assert!(cluster.kv_store.get("new-leader").is_some());
    assert!(
        cluster.kv_store.get("old-leader").is_none(),
        "nothing of the first leaks in"
    );
}

#[test]
fn the_term_adopted_from_a_snapshot_chunk_is_durable() {
    let dir = TestDir::new();
    {
        let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
        let bytes = snapshot_bytes(9, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "1")]);
        cluster.handle_rpc(
            2,
            chunk_from_leader(6, 9, 1, 0, bytes.len() as u64, &bytes[..10], false),
        );
        drain(&mut outputs, 2);
    }
    let (restarted, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(
        restarted.persistent.current_term, 6,
        "acknowledged, so it must survive a crash"
    );
}

#[test]
fn a_follower_receiving_a_snapshot_still_counts_as_reachable() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_chunk_bytes = 16;
    cluster.persistent.current_term = 2;
    cluster.become_leader();
    cluster.leader_state.next_index.insert(3, 4);
    cluster.broadcast_append_entries();
    drain(&mut outputs, 3);
    cluster.leader_state.last_ack.remove(&3);
    cluster.leader_state.ack_seq.remove(&3);

    cluster.handle_rpc(3, install_answer(2, 16, false, 5));

    assert!(
        cluster.leader_state.last_ack.contains_key(&3),
        "the answer proves it is reachable"
    );
    assert!(
        cluster.leader_state.ack_seq.contains_key(&3),
        "and names the round it answered"
    );
}
