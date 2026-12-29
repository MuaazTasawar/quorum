//! Nodes that keep their keys and values on the disk (`QUORUM_DATA=disk`).

use super::membership::*;
use super::*;
use storage::{DiskOptions, Listing};

/// The nodes this test starts from now on keep their data on the disk.
fn on_disk() {
    DATA_MODE.set(DataMode::Disk(DiskOptions::default()));
}

fn put_and_apply(cluster: &mut Cluster, key: &str, value: &str) {
    cluster.handle_client_command(put_command(key, value));
    let (term, seq, last) = (
        cluster.persistent.current_term,
        cluster.heartbeat_seq,
        cluster.log.last_index(),
    );
    cluster.handle_rpc(2, append_ack(term, seq, true, last));
    after_event(cluster);
}

/// A leader whose data is on the disk, having applied `count` writes and no checkpoint begun.
fn leader(dir: &TestDir, count: usize) -> (Cluster, Outputs) {
    on_disk();
    let (mut cluster, outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    cluster.handle_rpc(2, append_ack(1, 1, true, 1));
    after_event(&mut cluster);
    for i in 1..=count {
        put_and_apply(&mut cluster, &format!("k{i}"), "v");
    }
    (cluster, outputs)
}

fn data_files(dir: &TestDir) -> usize {
    let files = std::fs::read_dir(dir.path()).unwrap();
    files
        .filter(|f| {
            let path = f.as_ref().unwrap().path();
            path.extension().is_some_and(|e| e == "redb")
        })
        .count()
}

#[test]
fn a_checkpoint_takes_the_place_of_a_snapshot() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 3);
    cluster.config.snapshot_threshold = 4;
    // Node 3 has nothing yet, but the leader is told it has: nobody holds the log back.
    cluster.handle_rpc(3, append_ack(1, cluster.heartbeat_seq, true, 4));
    after_event(&mut cluster);
    assert!(cluster.taking_snapshot);
    // What is applied meanwhile is not part of it.
    put_and_apply(&mut cluster, "later", "v");
    settle(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 4);
    assert_eq!(cluster.log.base_index(), 4);
    assert!(cluster.kv_store.unsaved_bytes() > 0);
    assert!(cluster.data_file_bytes > 0);
    drop(cluster);

    let (cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!((cluster.log.base_index(), cluster.log.last_index()), (4, 5));
    assert_eq!(cluster.kv_store.get("k3"), Some(b"v".to_vec()));
    assert_eq!(cluster.kv_store.get("later"), None, "not committed yet");
}

#[test]
fn a_checkpoint_is_also_taken_once_much_was_written() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 0);
    cluster.disk_limits.checkpoint_bytes = 10_000;
    assert_eq!(cluster.config.snapshot_threshold, 0, "never by entries");
    let large = "x".repeat(4000);
    for (key, due) in [("a", false), ("b", false), ("c", true)] {
        put_and_apply(&mut cluster, key, &large);
        assert_eq!(cluster.taking_snapshot, due, "{key}");
    }
    settle(&mut cluster);
    assert_eq!(cluster.kv_store.unsaved_bytes(), 0);
    assert!(!cluster.taking_snapshot, "and not again for nothing");
}

#[test]
fn a_checkpoint_is_also_taken_once_the_last_is_old_if_anything_changed() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 2);
    assert!(!cluster.taking_snapshot);
    assert_eq!(cluster.kv_store.len(), 0, "counted at a checkpoint");
    cluster.disk_limits.checkpoint_every = Duration::ZERO;
    after_event(&mut cluster);
    assert!(cluster.taking_snapshot);
    settle(&mut cluster);
    assert_eq!(cluster.kv_store.len(), 2);
    assert!(!cluster.taking_snapshot, "nothing changed since");
}

#[test]
fn nothing_more_is_applied_while_the_disk_cannot_keep_up() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 0);
    cluster.disk_limits.checkpoint_bytes = 1;
    cluster.disk_limits.max_unsaved_bytes = 10_000;
    let large = "x".repeat(6000);
    put_and_apply(&mut cluster, "a", &large); // its checkpoint begins
    put_and_apply(&mut cluster, "b", &large);
    let applied = cluster.volatile.last_applied;
    put_and_apply(&mut cluster, "c", &large);
    assert_eq!(cluster.volatile.last_applied, applied);
    assert!(cluster.volatile.commit_index > applied);
    // Once there is room again it goes on by itself.
    settle(&mut cluster);
    assert_eq!(cluster.volatile.last_applied, cluster.volatile.commit_index);
    assert!(cluster.kv_store.get("c").is_some());
}

#[test]
fn a_follower_takes_no_entries_while_its_disk_cannot_keep_up() {
    let dir = TestDir::new();
    on_disk();
    let (mut cluster, mut outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.disk_limits.checkpoint_bytes = 1;
    cluster.disk_limits.max_unsaved_bytes = 1;
    let entries = vec![entry(1, 1, "a")];
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 1));
    after_event(&mut cluster);
    assert!(cluster.disk_is_behind());
    drain(&mut outputs, 2);

    let next = || append_request_committing(1, 2, 1, 1, vec![entry(1, 2, "b")], 2);
    let mut confirmed = |cluster: &mut Cluster| {
        cluster.handle_rpc(2, next());
        match &drain(&mut outputs, 2)[..] {
            [RpcMessage::AppendEntriesResponse(answer)] if answer.success => answer.match_index,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(confirmed(&mut cluster), 1, "it answers, and has not got it");
    assert_eq!(cluster.log.last_index(), 1);
    settle(&mut cluster);
    assert_eq!(confirmed(&mut cluster), 2);
    settle(&mut cluster);
    assert_eq!(cluster.volatile.last_applied, 2);
}

#[test]
fn a_leader_leaves_writes_in_the_queue_while_its_disk_cannot_keep_up() {
    let dir = TestDir::new();
    on_disk();
    let mut cluster = settled_leader(&dir);
    cluster.disk_limits.checkpoint_bytes = 10;
    cluster.disk_limits.max_unsaved_bytes = 1 << 20;
    cluster.taking_snapshot = true;
    cluster.kv_store.apply(&Command::Put {
        key: "a".into(),
        value: vec![0; 1000],
    });
    assert!(cluster.takes_writes());
    // While the log is trimmed the part that goes is still in memory: less may be added.
    cluster.trimming_log = true;
    assert!(!cluster.takes_writes());
    cluster.volatile.role = Role::Follower;
    assert!(cluster.takes_writes(), "to say who leads");
    cluster.volatile.role = Role::Leader;
    cluster.trimming_log = false;
    cluster.disk_limits.max_unsaved_bytes = 1000;
    assert!(!cluster.takes_writes());
}

#[test]
#[should_panic(expected = "checkpoint")]
fn a_checkpoint_that_fails_stops_the_node() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 1);
    cluster.handle_job_result(jobs::JobResult::Checkpointed {
        index: 2,
        result: Err("no space left".into()),
        took: Duration::ZERO,
    });
}

#[test]
#[should_panic(expected = "reading the data on disk")]
fn a_read_that_fails_stops_the_node() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 1);
    cluster.handle_job_result(jobs::JobResult::ReadFailed("damaged".into()));
}

#[test]
fn reads_that_need_the_disk_are_answered_and_limited() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 3);
    cluster.disk_limits.checkpoint_bytes = 1;
    settle(&mut cluster);
    assert_eq!(cluster.kv_store.unsaved_bytes(), 0);
    let ask = |cluster: &Cluster, read: Read, from_follower| {
        let (respond_to, mut answer) = oneshot::channel();
        cluster.answer_read(&read, respond_to, from_follower);
        answer.try_recv().unwrap()
    };
    let key = || Read::Key("k2".into());
    let answer = ask(&cluster, key(), false);
    assert!(matches!(answer, QueryResult::Value(Some(v)) if v == b"v"));
    let answer = ask(&cluster, key(), true);
    assert!(matches!(answer, QueryResult::FollowerValue(Some(_))));
    let keys = Read::Keys(Listing {
        prefix: "k".into(),
        after: None,
        limit: 2,
        max_bytes: 1000,
        values: false,
    });
    let answer = ask(&cluster, keys, true);
    let QueryResult::Page {
        page,
        from_follower: true,
    } = answer
    else {
        panic!("{answer:?}");
    };
    assert!(page.entries.len() == 2 && page.more);

    // As many as there may be are waiting for the disk already.
    let waiting = vec![cluster.disk_reads.clone(); cluster.max_pending()];
    assert!(matches!(
        ask(&cluster, key(), false),
        QueryResult::Overloaded
    ));
    drop(waiting);
    assert!(matches!(ask(&cluster, key(), false), QueryResult::Value(_)));
}

/// The snapshot pieces among what was sent to a peer.
fn pieces(outputs: &mut Outputs, peer: NodeId) -> Vec<InstallSnapshotRequest> {
    let sent = drain(outputs, peer).into_iter();
    sent.filter_map(|message| match message {
        RpcMessage::InstallSnapshot(piece) if !piece.data.is_empty() => Some(piece),
        _ => None,
    })
    .collect()
}

#[test]
fn a_checkpoint_is_sent_while_later_ones_are_taken_and_the_log_waits_for_it() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader(&dir, 5);
    cluster.disk_limits.checkpoint_bytes = 1;
    cluster.config.limits.max_lag_bytes = 1;
    // Node 3 is far behind, and the log it needs goes.
    settle(&mut cluster);
    super::snapshots::silence(&mut cluster, 3);
    cluster.heartbeat_tick();
    settle(&mut cluster);
    assert_eq!(
        (cluster.log.base_index(), 6),
        (6, cluster.persistence.snapshot_base())
    );
    drain(&mut outputs, 3);

    // It answers. While its snapshot is written, others write and checkpoints go on.
    let seq = cluster.heartbeat_seq;
    cluster.handle_rpc(3, append_ack(1, seq, false, 0));
    cluster.heartbeat_tick();
    assert!(cluster.loading_snapshot);
    put_and_apply(&mut cluster, "k6", "v");
    settle(&mut cluster);
    put_and_apply(&mut cluster, "k7", "v");
    settle(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 8);
    let sent = cluster.snapshot_cache.as_ref().expect("read to be sent").0;
    assert!(sent <= 8 && cluster.log.can_send_after(sent), "{sent}");
    let temporary = |dir: &TestDir| {
        let files = std::fs::read_dir(dir.path()).unwrap();
        let names = files.map(|f| f.unwrap().file_name().to_string_lossy().into_owned());
        names
            .filter(|n| n.contains("snap") && n != "snapshot.snap")
            .count()
    };
    assert_eq!(temporary(&dir), 1);

    cluster.heartbeat_tick();
    let piece = pieces(&mut outputs, 3).remove(0);
    assert!(piece.done, "it fits in one piece");
    assert_eq!(piece.last_included_index, sent);
    // What was sent is a snapshot like any other.
    let (metadata, state) = storage::decode_snapshot(&piece.data).unwrap();
    assert_eq!(metadata.last_included_index, sent);
    assert_eq!(state.get("k5"), Some(b"v".to_vec()));

    // Once it is there, the log goes on from it, and the file is not kept.
    cluster.handle_rpc(
        3,
        RpcMessage::InstallSnapshotResponse(raft_core::InstallSnapshotResponse {
            term: 1,
            last_included_index: sent,
            next_offset: piece.total_len,
            installed: true,
            seq: cluster.heartbeat_seq,
        }),
    );
    cluster.heartbeat_tick();
    assert!(cluster.snapshot_cache.is_none());
    for _ in 0..200 {
        if temporary(&dir) == 0 {
            return;
        }
        std::thread::sleep(Duration::from_millis(20)); // another thread deletes it
    }
    panic!("the file is still there");
}

/// A snapshot through entry 9, as a leader in memory or on the disk sends it.
fn receive(cluster: &mut Cluster) {
    let mut state = storage::KvStore::new();
    for i in 0..500 {
        state.apply(&Command::Put {
            key: format!("s{i}"),
            value: b"sent".to_vec(),
        });
    }
    let metadata = storage::SnapshotMetadata {
        last_included_index: 9,
        last_included_term: 1,
        membership: Membership::of_ids([1, 2, 3]),
    };
    let data = storage::encode_snapshot(&metadata, &state).unwrap();
    cluster.handle_rpc(
        2,
        RpcMessage::InstallSnapshot(InstallSnapshotRequest {
            term: 1,
            leader_id: 2,
            last_included_index: 9,
            last_included_term: 1,
            offset: 0,
            total_len: data.len() as u64,
            data,
            done: true,
            seq: 1,
        }),
    );
}

#[test]
fn a_snapshot_that_is_received_goes_to_a_new_file_and_the_old_one_is_deleted() {
    let dir = TestDir::new();
    on_disk();
    let (mut cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    let entries = vec![entry(1, 1, "old")];
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 1));
    settle(&mut cluster);
    assert!(cluster.kv_store.get("old").is_some());
    receive(&mut cluster);
    settle(&mut cluster);
    assert_eq!(cluster.snapshots_installed, 1);
    assert!(cluster.kv_store.is_on_disk());
    assert_eq!(cluster.kv_store.get("s499"), Some(b"sent".to_vec()));
    assert_eq!(cluster.kv_store.get("old"), None);
    assert_eq!(cluster.kv_store.len(), 500);
    assert_eq!(data_files(&dir), 1);
    drop(cluster);

    let (cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(cluster.volatile.last_applied, 9);
    assert_eq!(cluster.kv_store.get("s0"), Some(b"sent".to_vec()));
}

#[test]
fn a_backup_does_not_wait_for_a_checkpoint_nor_a_checkpoint_for_it() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 3);
    cluster.disk_limits.checkpoint_bytes = 1;
    after_event(&mut cluster);
    assert!(cluster.taking_snapshot);
    let (respond_to, mut reply) = oneshot::channel();
    cluster.handle_client_backup(ClientBackup { respond_to });
    let seq = cluster.heartbeat_seq;
    cluster.handle_rpc(2, append_ack(1, seq, true, 4));
    cluster.drive_backup();
    let Ok(BackupReply::Writing(mut written)) = reply.try_recv() else {
        panic!("it waits for the checkpoint");
    };
    assert!(run_job(&mut cluster), "the checkpoint");
    put_and_apply(&mut cluster, "later", "v");
    assert!(cluster.taking_snapshot, "the next one, before the backup");
    settle(&mut cluster);
    let backup = written.try_recv().unwrap().unwrap();
    assert_eq!(backup.metadata.last_included_index, 4);
}

#[test]
fn a_node_on_the_disk_keeps_little_log_behind_a_checkpoint() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader(&dir, 9);
    cluster.config.snapshot_retain = 1000;
    cluster.disk_limits.checkpoint_bytes = 1;
    cluster.disk_limits.retain_log_bytes = 300;
    cluster.handle_rpc(3, append_ack(1, cluster.heartbeat_seq, true, 10));
    settle(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 10);
    let base = cluster.log.base_index();
    assert!((1..10).contains(&base), "{base}");
}

#[test]
fn the_log_after_a_snapshot_that_is_being_written_or_sent_is_kept() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader(&dir, 5);
    cluster.disk_limits.checkpoint_bytes = 1;
    cluster.config.limits.max_lag_bytes = 1;
    settle(&mut cluster);
    super::snapshots::silence(&mut cluster, 3);
    cluster.heartbeat_tick();
    settle(&mut cluster);
    assert_eq!(cluster.log.base_index(), 6);
    let seq = cluster.heartbeat_seq;
    cluster.handle_rpc(3, append_ack(1, seq, false, 0));
    cluster.heartbeat_tick();
    assert!(cluster.loading_snapshot);
    let written = cluster.jobs.run_next().expect("the snapshot to be sent");

    // Before the node hears of it, there is another checkpoint, and node 3 is still one that the
    // log is not kept for.
    cluster.outrun.insert(3);
    put_and_apply(&mut cluster, "k6", "v");
    settle(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 7);
    assert_eq!(cluster.log.base_index(), 6);
    drain(&mut outputs, 3);
    cluster.handle_job_result(written);
    let piece = pieces(&mut outputs, 3).remove(0);
    assert_eq!(piece.last_included_index, 6, "older, but good enough");

    cluster.outrun.insert(3);
    put_and_apply(&mut cluster, "k7", "v");
    settle(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 8);
    assert_eq!(cluster.log.base_index(), 6);
}

fn stored_files(dir: &TestDir) -> usize {
    let files = std::fs::read_dir(dir.path()).unwrap();
    let names = files.map(|f| f.unwrap().file_name().to_string_lossy().into_owned());
    names.filter(|n| n.ends_with(".entries")).count()
}

/// A leader that node 3 has not confirmed anything to, with a log that is long for its limits.
fn leader_keeping_a_long_log(dir: &TestDir) -> (Cluster, Outputs) {
    let (mut cluster, outputs) = leader(dir, 0);
    cluster.disk_limits.checkpoint_bytes = 1;
    cluster.disk_limits.log_memory_bytes = 5_000;
    cluster.disk_limits.stored_log_bytes = 3_000;
    (cluster, outputs)
}

#[test]
fn a_long_log_that_is_kept_for_another_node_does_not_stay_in_memory() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = leader_keeping_a_long_log(&dir);
    let value = "x".repeat(1000);
    for i in 0..40 {
        put_and_apply(&mut cluster, &format!("k{i}"), &value);
        settle(&mut cluster);
        let in_memory = cluster.log.memory_bytes();
        assert!(in_memory < 7_000, "{in_memory} after {i}");
    }
    assert_eq!((cluster.log.base_index(), cluster.log.len()), (0, 41));
    let stored_through = cluster.log.stored_through();
    assert!(stored_through > 30, "{stored_through}");
    assert!(stored_files(&dir) > 5);

    // Node 3 gets all of it, wherever it is.
    drain(&mut outputs, 3);
    let mut follower: Vec<LogEntry> = Vec::new();
    cluster.handle_rpc(3, append_ack(1, cluster.heartbeat_seq, false, 0));
    for _ in 0..100 {
        for message in drain(&mut outputs, 3) {
            let RpcMessage::AppendEntries(request) = message else {
                continue;
            };
            follower.truncate(request.prev_log_index as usize);
            assert_eq!(follower.len() as u64, request.prev_log_index);
            follower.extend(request.entries);
        }
        let (has, seq) = (follower.len() as u64, cluster.heartbeat_seq);
        cluster.handle_rpc(3, append_ack(1, seq, true, has));
        settle(&mut cluster);
        if has == 41 {
            break;
        }
        cluster.heartbeat_tick();
    }
    assert_eq!(follower.len(), 41);
    let first = Command::decode(&follower[1].command).unwrap();
    assert!(matches!(first, Command::Put { key, .. } if key == "k0"));
    assert!(follower.iter().map(|e| e.index).eq(1..=41));
    // Nobody needs it any more.
    assert_eq!(cluster.log.base_index(), 41);
    assert_eq!(stored_files(&dir), 0);
    drop(cluster);
    let (cluster, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(cluster.log.last_index(), 41);
}

#[test]
fn the_log_is_not_rewritten_while_a_part_that_is_kept_is_stored() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_keeping_a_long_log(&dir);
    for i in 0..20 {
        put_and_apply(&mut cluster, &format!("k{i}"), &"x".repeat(1000));
        settle(&mut cluster);
    }
    let stored = cluster.log.stored_through();
    assert!(stored > 12, "{stored}");
    ack(&mut cluster, 3, stored - 1);
    assert_eq!(cluster.log.base_index(), 0);
    ack(&mut cluster, 3, stored);
    assert_eq!(cluster.log.base_index(), stored);
    assert_eq!(stored_files(&dir), 0);
}

#[test]
fn a_part_of_the_log_that_was_trimmed_while_it_was_stored_is_not_needed() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_keeping_a_long_log(&dir);
    cluster.disk_limits.log_memory_bytes = u64::MAX;
    for i in 0..9 {
        put_and_apply(&mut cluster, &format!("k{i}"), &"x".repeat(1000));
        settle(&mut cluster);
    }
    cluster.disk_limits.log_memory_bytes = 5_000;
    after_event(&mut cluster);
    assert!(cluster.storing_log);
    let stored = cluster.jobs.run_next().unwrap();
    assert_eq!(stored_files(&dir), 1);
    ack(&mut cluster, 3, 10);
    assert_eq!(cluster.log.base_index(), 10);
    cluster.handle_job_result(stored);
    assert_eq!((cluster.log.base_index(), cluster.log.len()), (10, 0));
    assert_eq!(stored_files(&dir), 0);
    assert!(!cluster.storing_log);
}

#[test]
fn a_node_that_cannot_store_its_log_keeps_it_in_memory_and_tries_again_later() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_keeping_a_long_log(&dir);
    cluster.disk_limits.log_memory_bytes = u64::MAX;
    for i in 0..9 {
        put_and_apply(&mut cluster, &format!("k{i}"), &"x".repeat(1000));
        settle(&mut cluster);
    }
    cluster.disk_limits.log_memory_bytes = 5_000;
    cluster.handle_job_result(jobs::JobResult::LogStored {
        first: 1,
        last: 3,
        result: Err("no space left".into()),
    });
    settle(&mut cluster);
    assert_eq!((cluster.log.stored_through(), cluster.log.len()), (0, 10));
    cluster.store_retry_at = Some(std::time::Instant::now());
    settle(&mut cluster);
    assert!(cluster.log.stored_through() > 0);
}

#[test]
fn what_is_not_in_a_checkpoint_yet_stays_in_memory() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = leader_keeping_a_long_log(&dir);
    for i in 0..9 {
        // Nobody confirms them, so they are not committed.
        cluster.handle_client_command(put_command(&format!("k{i}"), &"x".repeat(1000)));
        settle(&mut cluster);
    }
    assert!(cluster.log.memory_bytes() > 9_000);
    assert!(cluster.log.stored_through() <= 1);
    let last = cluster.log.last_index();
    cluster.handle_rpc(2, append_ack(1, cluster.heartbeat_seq, true, last));
    settle(&mut cluster);
    assert_eq!(cluster.volatile.last_applied, last);
    assert!(cluster.kv_store.get("k8").is_some());
}
