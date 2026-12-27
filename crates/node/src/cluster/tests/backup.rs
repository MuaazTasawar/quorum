//! When a backup may be taken, what is in it, and what it stands in the way of.

use super::*;
use tokio::sync::oneshot::error::TryRecvError;

fn ask(cluster: &mut Cluster) -> oneshot::Receiver<BackupReply> {
    let (respond_to, receiver) = oneshot::channel();
    cluster.handle_client_backup(ClientBackup { respond_to });
    cluster.drive_backup();
    receiver
}

type Written = oneshot::Receiver<Result<BackupFile, String>>;

fn writing(reply: &mut oneshot::Receiver<BackupReply>) -> Written {
    match reply.try_recv() {
        Ok(BackupReply::Writing(written)) => written,
        Ok(BackupReply::Busy) => panic!("busy"),
        Ok(BackupReply::NotLeader { .. }) => panic!("not the leader"),
        Err(e) => panic!("no answer: {e}"),
    }
}

fn is_waiting(reply: &mut oneshot::Receiver<BackupReply>) -> bool {
    matches!(reply.try_recv(), Err(TryRecvError::Empty))
}

/// Node 2 answers the newest round and holds the whole log; then what the event loop does at
/// the end of every pass.
fn node_2_confirms(cluster: &mut Cluster) {
    let (seq, last) = (cluster.heartbeat_seq, cluster.log.last_index());
    cluster.handle_rpc(2, append_ack(1, seq, true, last));
    cluster.apply_committed_entries();
    cluster.drive_reads();
    cluster.drive_backup();
}

fn files(dir: &TestDir) -> Vec<String> {
    std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("backup"))
        .collect()
}

fn state_in(dir: &TestDir) -> KvStore {
    let names = files(dir);
    assert_eq!(names.len(), 1, "{names:?}");
    storage::decode_snapshot_file(&dir.path().join(&names[0]))
        .unwrap()
        .1
}

#[test]
fn a_backup_waits_until_a_majority_confirms_the_leader_after_the_request() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let asked_at = cluster.heartbeat_seq;
    let mut reply = ask(&mut cluster);
    assert!(cluster.heartbeat_seq > asked_at, "a round is begun for it");

    // An answer to a round from before the request proves nothing.
    cluster.handle_rpc(2, append_ack(1, asked_at, true, 1));
    cluster.drive_backup();
    assert!(is_waiting(&mut reply));

    node_2_confirms(&mut cluster);
    writing(&mut reply);
}

#[test]
fn a_backup_holds_what_was_committed_when_it_was_asked_for_and_nothing_later() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    cluster.handle_client_command(put_command("before", "1"));
    node_2_confirms(&mut cluster);

    let mut reply = ask(&mut cluster);
    node_2_confirms(&mut cluster);
    let mut written = writing(&mut reply);

    // The node carries on while the file is written.
    cluster.handle_client_command(put_command("after", "2"));
    node_2_confirms(&mut cluster);
    assert!(cluster.kv_store.get("after").is_some());

    run_jobs(&mut cluster);
    let backup = written.try_recv().unwrap().unwrap();
    assert_eq!(backup.metadata.last_included_index, 2);
    assert_eq!(backup.metadata.last_included_term, 1);
    let state = state_in(&dir);
    assert!(state.get("before").is_some());
    assert!(state.get("after").is_none());

    assert!(!cluster.kv_store.is_frozen());
    assert!(cluster.kv_store.get("after").is_some());
    // It is not this node's own snapshot, and goes when it is done with.
    assert_eq!(cluster.persistence.snapshot_base(), 0);
    drop(backup);
    assert!(files(&dir).is_empty());
}

#[test]
fn what_is_committed_but_not_applied_yet_is_waited_for() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    cluster.handle_client_command(put_command("k", "v"));
    let seq = cluster.heartbeat_seq;
    cluster.handle_rpc(2, append_ack(1, seq, true, 2)); // committed, not applied
    let mut reply = ask(&mut cluster);
    let seq = cluster.heartbeat_seq;
    cluster.handle_rpc(2, append_ack(1, seq, true, 2)); // proven
    cluster.drive_backup();
    assert!(is_waiting(&mut reply));
    cluster.apply_committed_entries();
    cluster.drive_backup();
    writing(&mut reply);
}

#[test]
fn only_a_leader_takes_a_backup_and_losing_the_lead_ends_the_wait() {
    let dir = TestDir::new();
    let mut follower = build_cluster(&dir, &[2, 3]);
    follower.known_leader = Some(3);
    assert!(matches!(
        ask(&mut follower).try_recv(),
        Ok(BackupReply::NotLeader {
            leader_hint: Some(3)
        })
    ));

    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let mut reply = ask(&mut cluster);
    cluster.handle_rpc(2, higher_term_response(9));
    cluster.drive_backup();
    assert!(matches!(
        reply.try_recv(),
        Ok(BackupReply::NotLeader { .. })
    ));
}

#[test]
fn there_is_one_backup_at_a_time_until_its_file_is_gone() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let is_busy = |cluster: &mut Cluster| matches!(ask(cluster).try_recv(), Ok(BackupReply::Busy));

    let mut reply = ask(&mut cluster);
    assert!(is_busy(&mut cluster), "while one waits");
    node_2_confirms(&mut cluster);
    let mut written = writing(&mut reply);
    assert!(is_busy(&mut cluster), "while one is written");
    run_jobs(&mut cluster);
    let backup = written.try_recv().unwrap().unwrap();
    assert!(is_busy(&mut cluster), "while one is sent");
    drop(backup);
    assert!(is_waiting(&mut ask(&mut cluster)));
}

#[test]
fn a_client_that_leaves_does_not_block_the_next_backup() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    drop(ask(&mut cluster)); // left while waiting

    let mut reply = ask(&mut cluster);
    node_2_confirms(&mut cluster); // the round begun for the one that left
    node_2_confirms(&mut cluster);
    drop(writing(&mut reply)); // left while it was written
    run_jobs(&mut cluster);
    assert!(files(&dir).is_empty());
    assert!(!cluster.kv_store.is_frozen());

    assert!(is_waiting(&mut ask(&mut cluster)));
}

#[test]
fn a_backup_and_a_snapshot_take_turns() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    cluster.config.snapshot_threshold = 1;

    // A snapshot is being written: the backup waits.
    cluster.maybe_snapshot();
    assert!(cluster.taking_snapshot);
    let mut reply = ask(&mut cluster);
    node_2_confirms(&mut cluster);
    assert!(is_waiting(&mut reply));
    run_jobs(&mut cluster);
    cluster.drive_backup();
    let _written = writing(&mut reply);

    // A backup is being written: the snapshot waits.
    cluster.handle_client_command(put_command("k", "v"));
    node_2_confirms(&mut cluster);
    cluster.maybe_snapshot();
    assert!(!cluster.taking_snapshot);
    run_jobs(&mut cluster);
    cluster.maybe_snapshot();
    assert!(cluster.taking_snapshot);
    run_jobs(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 2);
}

#[test]
fn a_backup_that_cannot_be_written_says_why_and_the_node_carries_on() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let mut reply = ask(&mut cluster);
    node_2_confirms(&mut cluster);
    let mut written = writing(&mut reply);
    cluster.backup_written(Err("disk full".into()));
    assert_eq!(written.try_recv().unwrap().err().unwrap(), "disk full");
    assert!(!cluster.kv_store.is_frozen());
    cluster.handle_client_command(put_command("k", "v"));
    node_2_confirms(&mut cluster);
    assert!(cluster.kv_store.get("k").is_some());
}
