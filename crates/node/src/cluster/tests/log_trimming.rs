//! Trimming the log while the node carries on: what may happen between the start and the end.

use super::install_snapshot::{send_snapshot, snapshot_bytes};
use super::jobs::JobResult;
use super::membership::*;
use super::snapshots::*;
use super::*;

/// A follower of node 2 holding entries 1 to 6 of term 1, with 4 of them committed and in its
/// snapshot, whose shorter log file is due to be written.
fn trimming_follower(dir: &TestDir) -> (Cluster, Outputs) {
    let (mut cluster, outputs) = make_cluster_in(dir.path(), &[2, 3]);
    cluster.config.snapshot_threshold = 4;
    let entries = (1..=6).map(|i| put_log_entry(i, 1)).collect();
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, entries, 4));
    after_event(&mut cluster);
    assert!(run_job(&mut cluster), "the snapshot");
    after_event(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 4);
    assert!(cluster.trimming_log);
    (cluster, outputs)
}

fn append(cluster: &mut Cluster, entry: LogEntry) {
    let last = cluster.log.last_index();
    let term = cluster.log.term_at(last).unwrap();
    cluster.handle_rpc(
        2,
        append_request_committing(1, 2, last, term, vec![entry], 4),
    );
    after_event(cluster);
}

/// The log in memory, the log file, and whether it is still being trimmed.
fn state(cluster: &Cluster, dir: &TestDir) -> (u64, Vec<u64>, bool) {
    let file = wal_indices(dir.path());
    (cluster.log.base_index(), file, cluster.trimming_log)
}

fn unfinished_files(dir: &TestDir) -> usize {
    std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            let name = e.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with("trim.tmp")
        })
        .count()
}

#[test]
fn the_node_carries_on_while_the_shorter_file_is_written() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = trimming_follower(&dir);
    drain(&mut outputs, 2);
    append(&mut cluster, put_log_entry(7, 1));
    assert!(matches!(
        drain(&mut outputs, 2).pop(),
        Some(RpcMessage::AppendEntriesResponse(r)) if r.success && r.match_index == 7
    ));
    assert_eq!(state(&cluster, &dir), (0, (1..=7).collect(), true));

    // Written, but not in place yet: more arrives.
    let written = cluster.jobs.run_next().unwrap();
    append(&mut cluster, put_log_entry(8, 1));
    assert!(cluster.jobs.run_next().is_none(), "one at a time");
    assert_eq!(state(&cluster, &dir), (0, (1..=8).collect(), true));

    cluster.handle_job_result(written);
    assert_eq!(state(&cluster, &dir), (4, vec![5, 6, 7, 8], false));
    append(&mut cluster, put_log_entry(9, 1));
    assert_eq!(state(&cluster, &dir), (4, vec![5, 6, 7, 8, 9], false));
    assert!(!run_job(&mut cluster), "nothing more to trim");

    drop(cluster);
    let (restarted, _outputs) = make_cluster_in(dir.path(), &[2, 3]);
    assert_eq!(restarted.log.last_index(), 9);
    assert_eq!(restarted.volatile.last_applied, 4);
}

#[test]
fn entries_replaced_meanwhile_do_not_come_back() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = trimming_follower(&dir);
    let written = cluster.jobs.run_next().unwrap(); // holds entry 6 of term 1

    // A new leader, node 3, has another entry 6.
    let theirs = vec![put_log_entry(6, 2)];
    cluster.handle_rpc(3, append_request_committing(2, 3, 5, 1, theirs, 4));
    after_event(&mut cluster);
    cluster.handle_job_result(written);
    assert_eq!(state(&cluster, &dir), (0, (1..=6).collect(), false));
    assert_eq!(unfinished_files(&dir), 0);

    // The next one starts at once, from the log as it is now.
    after_event(&mut cluster);
    assert!(run_job(&mut cluster));
    assert_eq!(state(&cluster, &dir), (4, vec![5, 6], false));
    let file = Wal::replay(dir.path().join(WAL_FILE)).unwrap();
    assert_eq!(file[1].term, 2);
}

#[test]
fn a_snapshot_installed_meanwhile_is_not_undone() {
    let dir = TestDir::new();
    let (mut cluster, mut outputs) = trimming_follower(&dir);
    let written = cluster.jobs.run_next().unwrap();
    let bytes = snapshot_bytes(20, 1, &[(1, ""), (2, ""), (3, "")], &[("a", "b")]);
    send_snapshot(&mut cluster, &mut outputs, &bytes, 20, 1, bytes.len());
    assert_eq!(cluster.log.base_index(), 20);

    cluster.handle_job_result(written);
    assert_eq!(state(&cluster, &dir), (20, vec![], false));
    assert_eq!(unfinished_files(&dir), 0);
}

#[test]
fn a_lot_appended_meanwhile_is_added_by_another_job_but_not_for_ever() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = trimming_follower(&dir);
    let large = |index| LogEntry {
        term: 1,
        index,
        command: vec![0; 1_100_000],
    };
    // A little is added at the end, a lot is not; and other work waits for its turn.
    append(&mut cluster, large(7));
    cluster.jobs.submit(Box::new(|| JobResult::Freed));
    assert!(run_job(&mut cluster));
    assert_eq!(state(&cluster, &dir).0, 0);
    assert!(cluster.trimming_log);
    append(&mut cluster, put_log_entry(8, 1));
    assert!(run_job(&mut cluster));
    assert_eq!(state(&cluster, &dir), (4, vec![5, 6, 7, 8], false));
    assert!(run_job(&mut cluster) && !run_job(&mut cluster));

    // The log grows as fast as it can be written: it is trimmed all the same.
    let dir = TestDir::new();
    let (mut cluster, _outputs) = trimming_follower(&dir);
    let mut jobs = 0;
    while cluster.trimming_log {
        let next = cluster.log.last_index() + 1;
        append(&mut cluster, large(next));
        assert!(run_job(&mut cluster));
        jobs += 1;
    }
    assert_eq!(jobs, 9);
    assert_eq!(state(&cluster, &dir), (4, (5..=15).collect(), false));
}

#[test]
fn a_failure_leaves_the_log_alone_and_is_tried_again_after_a_while() {
    let dir = TestDir::new();
    let (mut cluster, _outputs) = trimming_follower(&dir);
    drop(cluster.jobs.run_next());
    cluster.handle_job_result(JobResult::LogRewritten {
        upto: 4,
        extended: 0,
        result: Err("no space left on device".to_string()),
    });
    append(&mut cluster, put_log_entry(7, 1));
    assert!(!run_job(&mut cluster), "not with the next event");
    assert_eq!(state(&cluster, &dir), (0, (1..=7).collect(), false));

    cluster.trim_retry_at = Some(raft_core::clock::now());
    after_event(&mut cluster);
    assert!(run_job(&mut cluster));
    assert_eq!(state(&cluster, &dir), (4, vec![5, 6, 7], false));
    assert!(cluster.trim_retry_at.is_none());
}
