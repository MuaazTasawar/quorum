//! Starting from a snapshot, taking snapshots and trimming the log.

use super::membership::*;
use super::*;

// ---- starting from a snapshot ---------------------------------------------

/// Writes a storage directory as a node leaves it after compaction: entries
/// 1..=`last_index` (each `Put k{i} = v{i}` in term 1), a snapshot of the state
/// through `base_index` carrying `membership`, and the log trimmed to match.
pub(super) fn write_snapshot_fixture(
    dir: &Path,
    base_index: u64,
    last_index: u64,
    membership: Membership,
) {
    let mut persistence = Persistence::open(dir).unwrap().persistence;
    let mut state = KvStore::new();
    for i in 1..=last_index {
        let command = Command::Put {
            key: format!("k{i}"),
            value: format!("v{i}").into_bytes(),
        };
        persistence
            .append(&LogEntry {
                term: 1,
                index: i,
                command: command.encode().unwrap(),
            })
            .unwrap();
        if i <= base_index {
            state.apply(&command);
        }
    }
    persistence
        .save_snapshot_and_compact(
            storage::SnapshotMetadata {
                last_included_index: base_index,
                last_included_term: 1,
                membership,
            },
            &state,
        )
        .unwrap();
}

pub(super) fn value_of(cluster: &Cluster, key: &str) -> Option<Vec<u8>> {
    cluster.kv_store.get(key).cloned()
}

#[test]
fn a_node_starts_from_its_snapshot_and_replays_only_what_follows_it() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);

    assert_eq!((cluster.log.base_index(), cluster.log.last_index()), (5, 7));
    assert_eq!(
        cluster.log.len(),
        2,
        "only the two entries after the snapshot are held"
    );
    assert_eq!(
        (cluster.volatile.commit_index, cluster.volatile.last_applied),
        (5, 5)
    );
    assert_eq!(
        value_of(&cluster, "k5"),
        Some(b"v5".to_vec()),
        "state came from the snapshot"
    );
    assert_eq!(value_of(&cluster, "k1"), Some(b"v1".to_vec()));
    assert_eq!(
        value_of(&cluster, "k6"),
        None,
        "entries after it are not committed yet"
    );

    // Once a leader says they are committed they are applied on top.
    cluster.handle_rpc(2, append_request_committing(1, 2, 7, 1, vec![], 7));
    settle(&mut cluster);
    assert_eq!(value_of(&cluster, "k6"), Some(b"v6".to_vec()));
    assert_eq!(value_of(&cluster, "k7"), Some(b"v7".to_vec()));
    assert_eq!(cluster.volatile.last_applied, 7);
}

#[test]
fn the_snapshots_published_position_starts_at_its_index() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 5, Membership::of_ids([1, 2, 3]));
    let (cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let snapshots = cluster.snapshot_tx.subscribe();
    cluster.publish_snapshot();
    let snapshot = snapshots.borrow().clone();
    assert_eq!(
        (
            snapshot.commit_index,
            snapshot.last_applied,
            snapshot.log_len
        ),
        (5, 5, 5)
    );
}

#[test]
fn the_snapshots_membership_replaces_the_one_from_the_environment() {
    let dir = TestDir::new();
    write_snapshot_fixture(
        dir.path(),
        4,
        4,
        Membership::new([
            (1, String::new()),
            (2, String::new()),
            (4, "node4:7000".to_string()),
        ]),
    );
    // The environment still says {1,2,3}: node 3 was removed and 4 added since.
    let (cluster, _outputs, connections) = make_cluster_recording(dir.path(), &[2, 3]);
    assert_eq!(members(&cluster), vec![1, 2, 4]);
    assert!(
        connections.lock().unwrap().contains_key(&4),
        "dials the member it learned of"
    );
    assert!(
        !cluster.peer_outboxes.contains_key(&3),
        "and drops the one that was removed"
    );
}

#[test]
fn configuration_entries_after_the_snapshot_build_on_the_snapshots_membership() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 3, 3, Membership::of_ids([1, 2, 3]));
    {
        let mut persistence = Persistence::open(dir.path()).unwrap().persistence;
        persistence
            .append(&LogEntry {
                term: 1,
                index: 4,
                command: Command::AddNode {
                    id: 4,
                    addr: "node4:7000".into(),
                }
                .encode()
                .unwrap(),
            })
            .unwrap();
    }
    let (cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(members(&cluster), vec![1, 2, 3, 4]);
    assert_eq!(
        cluster.history.len(),
        1,
        "only the entry after the snapshot is tracked"
    );
}

#[test]
fn a_node_with_no_snapshot_still_takes_its_membership_from_the_environment() {
    let dir = TestDir::new();
    let (cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(members(&cluster), vec![1, 2, 3]);
    assert_eq!(cluster.log.base_index(), 0);
}

#[test]
fn a_follower_with_a_snapshot_accepts_entries_that_overlap_it() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 7, Membership::of_ids([1, 2, 3]));
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);

    // The leader believes this node is only at index 2 and resends 3..=9.
    let entries: Vec<LogEntry> = (3..=9)
        .map(|i| {
            let command = Command::Put {
                key: format!("k{i}"),
                value: format!("v{i}").into_bytes(),
            };
            LogEntry {
                term: 1,
                index: i,
                command: command.encode().unwrap(),
            }
        })
        .collect();
    cluster.handle_rpc(2, append_request_committing(1, 2, 2, 1, entries, 9));
    settle(&mut cluster);

    match drain(&mut outputs, 2).pop() {
        Some(RpcMessage::AppendEntriesResponse(resp)) => {
            assert!(resp.success);
            assert_eq!(resp.match_index, 9);
        }
        other => panic!("expected an append response, got {other:?}"),
    }
    assert_eq!((cluster.log.base_index(), cluster.log.last_index()), (5, 9));
    assert_eq!(value_of(&cluster, "k9"), Some(b"v9".to_vec()));
    drop(cluster);
    // What reached the disk continues straight after the snapshot, with no
    // duplicates of 6 and 7 and nothing from before the snapshot.
    let recovered = Persistence::open(dir.path()).unwrap();
    assert_eq!(
        recovered
            .entries
            .iter()
            .map(|e| e.index)
            .collect::<Vec<_>>(),
        vec![6, 7, 8, 9]
    );
}

#[test]
fn a_leader_with_a_snapshot_commits_and_applies_new_writes() {
    let dir = TestDir::new();
    write_snapshot_fixture(dir.path(), 5, 5, Membership::of_ids([1, 2, 3]));
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 2;
    cluster.become_leader(); // no-op at index 6
    ack(&mut cluster, 2, 6);
    assert_eq!(cluster.volatile.commit_index, 6);

    let (put, mut rx) = put_command_with_receiver("new", "value");
    cluster.handle_client_command(put); // index 7
    ack(&mut cluster, 2, 7);
    assert!(matches!(rx.try_recv(), Ok(ClientCommandResult::Applied(_))));
    assert_eq!(value_of(&cluster, "new"), Some(b"value".to_vec()));
    assert_eq!(
        value_of(&cluster, "k3"),
        Some(b"v3".to_vec()),
        "snapshot state is intact"
    );
}

// ---- taking snapshots and trimming the log ---------------------------------

pub(super) fn put_log_entry(index: u64, term: Term) -> LogEntry {
    let command = Command::Put {
        key: format!("k{index}"),
        value: format!("v{index}").into_bytes(),
    };
    LogEntry {
        term,
        index,
        command: command.encode().unwrap(),
    }
}

/// A follower (leader is node 2, term 1) that has been told entries `from..=to`
/// are all committed, and has applied them.
pub(super) fn follower_applies(cluster: &mut Cluster, from: u64, to: u64) {
    let entries: Vec<LogEntry> = (from..=to).map(|i| put_log_entry(i, 1)).collect();
    let prev_term = if from > 1 { 1 } else { 0 };
    cluster.handle_rpc(
        2,
        append_request_committing(1, 2, from - 1, prev_term, entries, to),
    );
    settle(cluster);
}

pub(super) fn wal_indices(dir: &Path) -> Vec<u64> {
    storage::Wal::replay(dir.join(storage::WAL_FILE))
        .unwrap()
        .iter()
        .map(|e| e.index)
        .collect()
}

pub(super) fn snapshots_on(cluster: &Cluster) -> ClusterSnapshot {
    let rx = cluster.snapshot_tx.subscribe();
    cluster.publish_snapshot();
    let snapshot = rx.borrow().clone();
    snapshot
}

#[test]
fn snapshots_are_off_by_default_and_the_log_is_never_trimmed() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    follower_applies(&mut cluster, 1, 12);
    assert_eq!(cluster.persistence.snapshot_base(), 0);
    assert_eq!(cluster.log.base_index(), 0);
    assert_eq!(wal_indices(dir.path()).len(), 12);
    assert_eq!(snapshots_on(&cluster).snapshots_taken, 0);
}

#[test]
fn nothing_happens_below_the_threshold() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 10;
    follower_applies(&mut cluster, 1, 9);
    assert_eq!(cluster.persistence.snapshot_base(), 0);
    follower_applies(&mut cluster, 10, 10);
    assert_eq!(cluster.persistence.snapshot_base(), 10, "now it is due");
}

#[test]
fn a_snapshot_is_taken_when_enough_has_been_applied_and_the_log_is_trimmed() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 3;
    follower_applies(&mut cluster, 1, 5);

    assert_eq!(cluster.persistence.snapshot_base(), 5);
    assert_eq!((cluster.log.base_index(), cluster.log.last_index()), (5, 5));
    assert!(
        wal_indices(dir.path()).is_empty(),
        "the file shrank to nothing"
    );
    let published = snapshots_on(&cluster);
    assert_eq!(
        (
            published.snapshot_index,
            published.log_base,
            published.snapshots_taken
        ),
        (5, 5, 1)
    );

    let (metadata, state) = storage::load_snapshot(dir.path().join(storage::SNAPSHOT_FILE))
        .unwrap()
        .expect("the snapshot is on disk");
    assert_eq!(
        (metadata.last_included_index, metadata.last_included_term),
        (5, 1)
    );
    assert_eq!(state.get("k5"), Some(&b"v5".to_vec()));
    assert_eq!(state.len(), 5);
    assert_eq!(metadata.membership.ids().collect::<Vec<_>>(), vec![1, 2, 3]);
}

#[test]
fn entries_just_behind_the_snapshot_are_retained_for_followers_that_lag() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 3;
    cluster.config.snapshot_retain = 2;
    follower_applies(&mut cluster, 1, 5);

    assert_eq!(cluster.persistence.snapshot_base(), 5);
    assert_eq!(cluster.log.base_index(), 3, "5 minus the 2 retained");
    assert_eq!(wal_indices(dir.path()), vec![4, 5]);
}

#[test]
fn a_node_restarts_from_the_snapshot_it_took_and_carries_on() {
    let dir = TestDir::new();
    {
        let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
        cluster.config.snapshot_threshold = 4;
        cluster.config.snapshot_retain = 1;
        follower_applies(&mut cluster, 1, 6);
        follower_applies(&mut cluster, 7, 8);
    }
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(
        cluster.persistence.snapshot_base(),
        6,
        "the snapshot taken at 6"
    );
    assert_eq!(
        (cluster.volatile.last_applied, cluster.log.last_index()),
        (6, 8)
    );
    for key in ["k1", "k6"] {
        assert!(
            cluster.kv_store.get(key).is_some(),
            "{key} came from the snapshot"
        );
    }
    assert!(
        cluster.kv_store.get("k7").is_none(),
        "7 and 8 are replayed once committed"
    );

    cluster.handle_rpc(2, append_request_committing(1, 2, 8, 1, vec![], 8));
    settle(&mut cluster);
    assert_eq!(cluster.kv_store.get("k8"), Some(&b"v8".to_vec()));
    assert_eq!(
        cluster.kv_store.len(),
        8,
        "every write, none lost, none doubled"
    );
}

#[test]
fn the_membership_at_the_snapshot_is_what_the_snapshot_records() {
    let dir = TestDir::new();
    {
        let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
        cluster.config.snapshot_threshold = 3;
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
        let entries = vec![
            put_log_entry(1, 1),
            add4,
            put_log_entry(3, 1),
            put_log_entry(4, 1),
        ];
        cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 4));
        settle(&mut cluster);
        assert_eq!(cluster.persistence.snapshot_base(), 4);
        assert_eq!(
            members(&cluster),
            vec![1, 2, 3, 4],
            "unchanged by trimming the log"
        );
    }
    // The entry that added node 4 is gone from the log; only the snapshot knows.
    assert!(wal_indices(dir.path()).is_empty());
    let (restarted, _outputs, connections) = make_cluster_recording(dir.path(), &[2, 3]);
    assert_eq!(members(&restarted), vec![1, 2, 3, 4]);
    assert!(connections.lock().unwrap().contains_key(&4));
}

#[test]
fn a_leader_keeps_the_log_its_slowest_peer_still_needs() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 2;
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // no-op at index 1
    ack(&mut cluster, 2, 1);
    for _ in 0..2 {
        let (put, _rx) = put_command_with_receiver("k", "v");
        cluster.handle_client_command(put);
    }
    ack(&mut cluster, 2, 3); // 1 and 2 are a majority: committed and applied through 3

    assert_eq!(
        cluster.persistence.snapshot_base(),
        3,
        "a snapshot is taken regardless"
    );
    assert_eq!(
        cluster.log.base_index(),
        0,
        "but node 3 has confirmed nothing: keep it all"
    );
    assert_eq!(wal_indices(dir.path()).len(), 3);

    ack(&mut cluster, 3, 2); // node 3 catches up part of the way
    assert_eq!(
        cluster.log.base_index(),
        2,
        "trimmed exactly as far as the slowest peer"
    );

    ack(&mut cluster, 3, 3);
    assert_eq!(cluster.log.base_index(), 3);
}

/// Makes it long ago that `peer` last answered this leader.
fn silence(cluster: &mut Cluster, peer: NodeId) {
    let long_ago = std::time::Instant::now()
        .checked_sub(Duration::from_secs(60))
        .expect("the machine has been up for a minute");
    cluster.leader_state.last_ack.insert(peer, long_ago);
}

/// Node 1 leads 2 and 3 with snapshots at every second entry. Entries 1 to 3 are committed
/// with node 2; node 3 has confirmed nothing, so it holds back all three.
fn leader_with_a_lagging_peer(dir: &TestDir, max_lag_bytes: u64) -> (Cluster, Outputs) {
    let (mut cluster, outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 2;
    cluster.config.limits.max_lag_bytes = max_lag_bytes;
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    for _ in 0..2 {
        let (put, _rx) = put_command_with_receiver("k", "v");
        cluster.handle_client_command(put);
    }
    ack(&mut cluster, 2, 3);
    assert_eq!(
        (
            cluster.persistence.snapshot_base(),
            cluster.log.base_index()
        ),
        (3, 0)
    );
    (cluster, outputs)
}

/// One heartbeat interval, and the trimming that follows every event.
fn tick(cluster: &mut Cluster) {
    cluster.heartbeat_tick();
    cluster.maybe_snapshot();
    while cluster.trimming_log {
        assert!(run_job(cluster));
    }
}

#[test]
fn a_silent_peer_that_holds_back_too_much_log_no_longer_holds_it_back() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_a_lagging_peer(&dir, 50);

    // It answers, and this leader does not know yet what it has: the log is kept for it.
    tick(&mut cluster);
    assert_eq!(cluster.log.base_index(), 0);
    assert!(!cluster.has_given_up_on(3));

    silence(&mut cluster, 3);
    drain(&mut outputs, 3);
    tick(&mut cluster);
    assert_eq!(cluster.log.base_index(), 3, "trimmed up to the snapshot");
    assert_eq!(wal_indices(dir.path()), Vec::<u64>::new());
    let shown = cluster.peer_snapshots();
    assert_eq!(
        shown.iter().map(|p| p.log_given_up).collect::<Vec<_>>(),
        vec![false, true]
    );

    // It answers again: it is sent the snapshot, and the log waits for it from here on.
    cluster.leader_state.next_index.insert(3, 1);
    ack(&mut cluster, 3, 0);
    assert!(!cluster.has_given_up_on(3));
    drain(&mut outputs, 3);
    cluster.heartbeat_tick();
    run_jobs(&mut cluster);
    assert!(cluster.snapshot_sends.contains_key(&3));
    for _ in 0..4 {
        let (put, _rx) = put_command_with_receiver("k", "v");
        cluster.handle_client_command(put);
    }
    ack(&mut cluster, 2, 7);
    tick(&mut cluster);
    assert!(cluster.persistence.snapshot_base() > 3);
    assert_eq!(cluster.log.base_index(), 3, "not trimmed past its transfer");
}

#[test]
fn a_silent_peer_within_the_limit_or_without_one_keeps_its_log() {
    for limit in [1_000_000, 0] {
        let dir = TestDir::new();
        let (mut cluster, _outputs) = leader_with_a_lagging_peer(&dir, limit);
        silence(&mut cluster, 3);
        tick(&mut cluster);
        assert_eq!(cluster.log.base_index(), 0, "limit {limit}");
        assert!(!cluster.peer_snapshots()[1].log_given_up);
    }
}

#[test]
fn the_log_is_kept_for_a_silent_peer_if_the_snapshot_is_too_large_to_send() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_a_lagging_peer(&dir, 50);
    silence(&mut cluster, 3);
    // Sparse: the length is set, nothing that large is written.
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join(storage::SNAPSHOT_FILE))
        .unwrap()
        .set_len(raft_core::MAX_SNAPSHOT_BYTES + 1)
        .unwrap();
    // That can take seconds on a slow disk: node 2 has answered meanwhile, or the leader
    // would step down.
    let now = raft_core::clock::now();
    cluster.leader_state.record_ack(2, now);
    tick(&mut cluster);
    assert_eq!(cluster.log.base_index(), 0);
}

/// Commits `count` writes of `bytes` bytes to `key` with node 2, taking snapshots on the way.
fn write_with_node_2(cluster: &mut Cluster, key: &str, bytes: usize, count: usize) {
    for _ in 0..count {
        let (put, _rx) = put_command_with_receiver(key, &"x".repeat(bytes));
        cluster.handle_client_command(put);
        let last = cluster.log.last_index();
        ack(cluster, 2, last);
    }
}

/// Node 1 leads 2 and 3 with snapshots at every second entry and a limit of 1000 bytes. Both
/// have entry 2, a value of `state_bytes`; node 3 answers but confirms nothing after it.
fn leader_with_a_slow_peer(dir: &TestDir, state_bytes: usize) -> (Cluster, Outputs) {
    let (mut cluster, outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 2;
    cluster.config.limits.max_lag_bytes = 1_000;
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    write_with_node_2(&mut cluster, "state", state_bytes, 1);
    ack(&mut cluster, 3, 2);
    (cluster, outputs)
}

/// A heartbeat interval in which node 3 answers, but has got no further.
fn tick_answered(cluster: &mut Cluster) {
    let now = raft_core::clock::now();
    cluster.leader_state.record_ack(2, now);
    cluster.leader_state.record_ack(3, now);
    tick(cluster);
}

fn installed(cluster: &mut Cluster, from: NodeId, index: u64) {
    let resp = InstallSnapshotResponse {
        term: cluster.persistent.current_term,
        next_offset: 0,
        installed: true,
        last_included_index: index,
        seq: cluster.heartbeat_seq,
    };
    cluster.handle_rpc(from, RpcMessage::InstallSnapshotResponse(resp));
    settle(cluster);
}

#[test]
fn a_slow_peer_missing_more_log_than_the_snapshot_is_sent_the_snapshot() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_a_slow_peer(&dir, 10);
    write_with_node_2(&mut cluster, "k", 200, 10);
    assert_eq!(cluster.log.base_index(), 2, "kept until the next heartbeat");
    let snapshot = cluster.persistence.snapshot_base();
    assert!(snapshot > 10);

    tick_answered(&mut cluster);
    assert_eq!(cluster.log.base_index(), snapshot, "no longer held back");
    let shown = cluster.peer_snapshots();
    assert_eq!(
        shown.iter().map(|p| p.outrun_total).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(!shown[1].log_given_up, "that is for a silent peer");

    tick_answered(&mut cluster);
    run_jobs(&mut cluster);
    assert_eq!(cluster.snapshot_sends[&3].last_included_index(), snapshot);

    // However much is written during the transfer, what follows that snapshot is kept, and the
    // transfer is not replaced by one of a newer snapshot.
    for _ in 0..3 {
        write_with_node_2(&mut cluster, "k", 200, 10);
        tick_answered(&mut cluster);
        run_jobs(&mut cluster);
    }
    assert!(cluster.persistence.snapshot_base() > snapshot + 20);
    assert_eq!(cluster.log.base_index(), snapshot);
    assert_eq!(cluster.snapshot_sends[&3].last_included_index(), snapshot);
    assert_eq!(cluster.peer_snapshots()[1].outrun_total, 1);

    // Installed: it goes on from the log.
    drain(&mut outputs, 3);
    installed(&mut cluster, 3, snapshot);
    let sent = drain(&mut outputs, 3);
    assert!(
        matches!(&sent[..], [RpcMessage::AppendEntries(r), ..]
            if r.prev_log_index == snapshot && !r.entries.is_empty()),
        "{sent:?}"
    );
}

#[test]
fn a_slow_peer_is_sent_the_log_while_that_is_less_than_the_snapshot() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_a_slow_peer(&dir, 20_000);
    write_with_node_2(&mut cluster, "k", 200, 20);
    tick_answered(&mut cluster);
    assert_eq!(
        cluster.log.base_index(),
        2,
        "over the limit, but the shorter way"
    );
    assert_eq!(cluster.peer_snapshots()[1].outrun_total, 0);

    write_with_node_2(&mut cluster, "k", 200, 100);
    tick_answered(&mut cluster);
    assert_eq!(
        cluster.log.base_index(),
        cluster.persistence.snapshot_base()
    );
    assert_eq!(cluster.peer_snapshots()[1].outrun_total, 1);
}

#[test]
fn a_peer_is_only_outrun_if_it_answers_and_the_leader_knows_what_it_has() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_a_slow_peer(&dir, 10);
    write_with_node_2(&mut cluster, "k", 200, 10);

    // As right after an election: next to be sent the newest entry, nothing confirmed yet.
    let last = cluster.log.last_index();
    cluster.leader_state.match_index.insert(3, 0);
    cluster.leader_state.next_index.insert(3, last + 1);
    tick_answered(&mut cluster);
    assert_eq!(cluster.log.base_index(), 2);

    cluster.leader_state.match_index.insert(3, 2);
    silence(&mut cluster, 3);
    cluster.heartbeat_tick();
    assert!(cluster.has_given_up_on(3));
    assert_eq!(cluster.peer_snapshots()[1].outrun_total, 0);

    // Counted once, however long it takes until the log can be trimmed.
    let now = raft_core::clock::now();
    cluster.leader_state.record_ack(3, now);
    cluster.heartbeat_tick();
    cluster.heartbeat_tick();
    assert_eq!(cluster.peer_snapshots()[1].outrun_total, 1);
}

#[test]
fn a_slow_peer_within_the_limit_or_without_one_keeps_its_log() {
    for limit in [1_000_000, 0] {
        let dir = TestDir::new();
        let (mut cluster, _outputs) = leader_with_a_slow_peer(&dir, 10);
        cluster.config.limits.max_lag_bytes = limit;
        write_with_node_2(&mut cluster, "k", 200, 20);
        tick_answered(&mut cluster);
        assert_eq!(cluster.log.base_index(), 2, "limit {limit}");
    }
}

#[test]
fn the_log_is_kept_for_a_slow_peer_if_the_snapshot_is_too_large_to_send() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_a_slow_peer(&dir, 10);
    write_with_node_2(&mut cluster, "k", 200, 20);
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join(storage::SNAPSHOT_FILE))
        .unwrap()
        .set_len(raft_core::MAX_SNAPSHOT_BYTES + 1)
        .unwrap();
    tick_answered(&mut cluster);
    assert_eq!(cluster.log.base_index(), 2);
}

#[test]
fn a_slow_peer_does_not_have_the_log_file_rewritten_with_every_answer() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_a_slow_peer(&dir, 10);
    cluster.config.limits.max_lag_bytes = 0;
    write_with_node_2(&mut cluster, "k", 10, 30);
    assert_eq!(
        (cluster.log.base_index(), cluster.log.last_index()),
        (2, 32)
    );

    // At 12, 10 entries can go and 20 stay; before that, less than half as many.
    for confirmed in 3..12 {
        ack(&mut cluster, 3, confirmed);
        assert_eq!(cluster.log.base_index(), 2, "at {confirmed}");
    }
    ack(&mut cluster, 3, 12);
    assert_eq!(cluster.log.base_index(), 12);
    assert_eq!(wal_indices(dir.path()), (13..=32).collect::<Vec<_>>());

    // With nobody holding it back, the log is trimmed however little that saves.
    ack(&mut cluster, 3, 32);
    let trimmed = cluster.log.base_index();
    assert_eq!(trimmed, cluster.persistence.snapshot_base());
    cluster.config.snapshot_retain = 20;
    write_with_node_2(&mut cluster, "k", 10, 22);
    ack(&mut cluster, 3, 54);
    assert_eq!(
        cluster.log.base_index(),
        cluster.persistence.snapshot_base() - 20
    );
}

#[test]
fn the_log_after_a_snapshot_is_kept_from_the_moment_its_transfer_starts() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_with_a_slow_peer(&dir, 10);
    write_with_node_2(&mut cluster, "k", 200, 10);
    tick_answered(&mut cluster);
    let snapshot = cluster.persistence.snapshot_base();
    // An answer from the peer starts the transfer, before the next heartbeat.
    let seq = cluster.heartbeat_seq;
    cluster.send_append_entries_to(3, seq);
    run_jobs(&mut cluster);
    assert!(cluster.snapshot_sends.contains_key(&3));

    write_with_node_2(&mut cluster, "k", 200, 10);
    assert!(cluster.persistence.snapshot_base() > snapshot);
    assert_eq!(cluster.log.base_index(), snapshot);
    installed(&mut cluster, 3, snapshot);
    write_with_node_2(&mut cluster, "k", 200, 2);
    assert_eq!(
        cluster.log.base_index(),
        snapshot,
        "nor once it is installed"
    );
}

#[test]
fn no_snapshot_is_read_or_kept_in_memory_for_a_silent_peer() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_with_a_lagging_peer(&dir, 50);
    silence(&mut cluster, 3);
    cluster.leader_state.next_index.insert(3, 1);
    tick(&mut cluster);
    assert_eq!(cluster.log.base_index(), 3);
    drain(&mut outputs, 3);

    // It is still knocked on every heartbeat, with nothing in hand.
    cluster.heartbeat_tick();
    let sent = drain(&mut outputs, 3);
    assert!(
        matches!(&sent[..], [RpcMessage::InstallSnapshot(r)] if r.data.is_empty() && !r.done),
        "{sent:?}"
    );
    assert!(!run_job(&mut cluster), "the snapshot was not read");

    // It answers, a transfer starts, and it falls silent in the middle.
    ack(&mut cluster, 3, 0);
    cluster.heartbeat_tick();
    run_jobs(&mut cluster);
    assert!(cluster.snapshot_sends.contains_key(&3) && cluster.snapshot_cache.is_some());
    silence(&mut cluster, 3);
    cluster.heartbeat_tick();
    assert!(cluster.snapshot_sends.is_empty());
    assert!(cluster.snapshot_cache.is_none(), "its memory is freed");
}

#[test]
fn a_learner_that_is_still_catching_up_also_holds_the_log_back() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 2;
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    ack(&mut cluster, 2, 1);
    ack(&mut cluster, 3, 1);
    let _add = request_change(&mut cluster, add(4)); // learner 4 starts at match 0
    for _ in 0..2 {
        let (put, _rx) = put_command_with_receiver("k", "v");
        cluster.handle_client_command(put);
    }
    ack(&mut cluster, 2, 3);
    ack(&mut cluster, 3, 3);
    assert_eq!(cluster.persistence.snapshot_base(), 3);
    assert_eq!(
        cluster.log.base_index(),
        0,
        "the learner could not be sent trimmed entries"
    );
}

#[test]
fn a_failed_snapshot_is_logged_and_retried_later_not_fatal() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 2;
    // Something is in the way of the snapshot file: the write cannot succeed.
    std::fs::create_dir(dir.path().join(storage::SNAPSHOT_FILE)).unwrap();

    follower_applies(&mut cluster, 1, 4);
    assert_eq!(cluster.volatile.last_applied, 4, "the node carries on");
    assert_eq!(cluster.snapshots_taken, 0);
    assert_eq!(cluster.persistence.snapshot_base(), 0);
    assert_eq!(cluster.log.base_index(), 0, "and the log is untouched");
    assert_eq!(cluster.kv_store.len(), 4);

    // Not retried on every event, only once another threshold's worth is applied.
    assert_eq!(
        cluster.snapshot_retry_after, 6,
        "backs off for another threshold's worth"
    );
    follower_applies(&mut cluster, 5, 5);
    assert_eq!(cluster.snapshots_taken, 0);

    std::fs::remove_dir(dir.path().join(storage::SNAPSHOT_FILE)).unwrap();
    follower_applies(&mut cluster, 6, 6);
    assert_eq!(cluster.snapshots_taken, 1, "the obstacle is gone: it works");
    assert_eq!(cluster.persistence.snapshot_base(), 6);
}

#[test]
fn a_snapshot_does_not_include_a_configuration_change_that_is_not_applied_yet() {
    let dir = TestDir::new();
    {
        let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
        cluster.config.snapshot_threshold = 3;
        let add4 = LogEntry {
            term: 1,
            index: 5,
            command: Command::AddNode {
                id: 4,
                addr: "node4:7000".into(),
            }
            .encode()
            .unwrap(),
        };
        let mut entries: Vec<LogEntry> = (1..=4).map(|i| put_log_entry(i, 1)).collect();
        entries.push(add4);
        // Entry 5 (the change) is in the log, so it is already in effect here, but
        // only 1..=4 are committed and applied.
        cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 4));
        settle(&mut cluster);
        assert_eq!(cluster.persistence.snapshot_base(), 4);
        assert_eq!(members(&cluster), vec![1, 2, 3, 4]);
    }
    let (metadata, _) = storage::load_snapshot(dir.path().join(storage::SNAPSHOT_FILE))
        .unwrap()
        .unwrap();
    assert_eq!(
        metadata.membership.ids().collect::<Vec<_>>(),
        vec![1, 2, 3],
        "the snapshot describes the cluster as of index 4, before the change"
    );
    // The change is still in the log tail, so a restart puts it back into effect.
    let (restarted, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    assert_eq!(members(&restarted), vec![1, 2, 3, 4]);
}

#[test]
fn the_node_carries_on_while_its_snapshot_is_written() {
    let dir = TestDir::new();
    {
        let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
        cluster.config.snapshot_threshold = 4;
        let entries: Vec<LogEntry> = (1..=4).map(|i| put_log_entry(i, 1)).collect();
        cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 4));
        after_event(&mut cluster);
        assert!(cluster.taking_snapshot);
        assert_eq!(cluster.persistence.snapshot_base(), 0, "not yet");
        assert_eq!(cluster.log.base_index(), 0, "so nothing is trimmed");
        drain(&mut outputs, 2);

        // More is written meanwhile: k2 again, and enough for another snapshot to be due.
        let mut more: Vec<LogEntry> = (5..=9).map(|i| put_log_entry(i, 1)).collect();
        more[0].command = Command::Put {
            key: "k2".into(),
            value: b"later".to_vec(),
        }
        .encode()
        .unwrap();
        cluster.handle_rpc(2, append_request_committing(1, 2, 4, 1, more, 9));
        after_event(&mut cluster);
        assert_eq!(cluster.volatile.last_applied, 9, "applied at once");
        assert_eq!(value_of(&cluster, "k2"), Some(b"later".to_vec()));
        assert!(matches!(
            drain(&mut outputs, 2).pop(),
            Some(RpcMessage::AppendEntriesResponse(r)) if r.success
        ));

        assert!(run_job(&mut cluster));
        assert!(!run_job(&mut cluster), "only one snapshot at a time");
        assert!(!cluster.kv_store.is_frozen(), "changes are folded back in");
        assert_eq!(cluster.persistence.snapshot_base(), 4);
        assert_eq!(cluster.snapshots_taken, 1);
        let (_, state) = storage::load_snapshot(dir.path().join(storage::SNAPSHOT_FILE))
            .unwrap()
            .unwrap();
        assert_eq!(state.len(), 4, "the state as of 4, and nothing after it");
        assert_eq!(state.get("k2"), Some(&b"v2".to_vec()));

        // The next one, due already, follows and includes what was written meanwhile.
        settle(&mut cluster);
        assert_eq!(cluster.persistence.snapshot_base(), 9);
        assert_eq!(value_of(&cluster, "k2"), Some(b"later".to_vec()));
    }
    let (restarted, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(value_of(&restarted, "k2"), Some(b"later".to_vec()));
    assert_eq!(restarted.kv_store.len(), 8);
}

#[test]
fn a_panic_in_snapshot_work_is_an_error_like_any_other() {
    let failed: Result<(), String> = jobs::guarded(|| -> Result<(), String> { panic!("boom") });
    assert!(failed.unwrap_err().contains("panicked"));
}
