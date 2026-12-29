//! Removing expired keys through the log.

use super::*;
use storage::{Transaction, Write, MAX_EXPIRED_PER_ENTRY};

const LONG_AGO: u64 = 1_000;

fn in_an_hour() -> u64 {
    raft_core::clock::wall_ms() + 3_600_000
}

/// Puts keys that expire at `expires_at_ms` straight into the node's state.
fn hold(cluster: &mut Cluster, keys: impl IntoIterator<Item = String>, expires_at_ms: u64) {
    for key in keys {
        cluster.kv_store.apply(&Command::ExpiringTransaction {
            transaction: Transaction {
                checks: Vec::new(),
                writes: vec![Write {
                    key,
                    value: Some(b"v".to_vec()),
                }],
            },
            expires_at_ms: BTreeMap::from([(0, expires_at_ms)]),
        });
    }
}

fn is_expiry(cluster: &Cluster, index: u64) -> bool {
    let entry = cluster.log.get(index).unwrap();
    matches!(
        Command::decode(&entry.command).unwrap(),
        Command::ExpireKeys { .. }
    )
}

/// Node 2 stores everything the leader has, and the leader applies what that commits.
fn confirm(cluster: &mut Cluster) {
    let ack = append_ack(1, cluster.heartbeat_seq, true, cluster.log.last_index());
    cluster.handle_rpc(2, ack);
    cluster.apply_committed_entries();
}

#[test]
fn a_leader_logs_nothing_until_a_key_has_expired() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    cluster.heartbeat_tick();
    hold(&mut cluster, ["later".into()], in_an_hour());
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 1);

    hold(&mut cluster, ["now".into()], LONG_AGO);
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 2);
    assert!(is_expiry(&cluster, 2));
    // It is gone when the entry is applied, not before.
    assert!(cluster.kv_store.get("now").is_some());
    confirm(&mut cluster);
    assert!(cluster.kv_store.get("now").is_none());
    assert!(cluster.kv_store.get("later").is_some());
}

#[test]
fn the_next_entry_waits_for_the_one_before() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    hold(&mut cluster, ["a".into()], LONG_AGO);
    for _ in 0..5 {
        cluster.heartbeat_tick();
    }
    assert_eq!(cluster.log.last_index(), 2, "one is enough");
    confirm(&mut cluster);
    hold(&mut cluster, ["b".into()], LONG_AGO);
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 3);
}

#[test]
fn many_expired_keys_are_removed_by_several_entries_without_waiting_for_a_heartbeat() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    let keys = 2 * MAX_EXPIRED_PER_ENTRY + 1;
    hold(&mut cluster, (0..keys).map(|n| format!("k{n}")), LONG_AGO);
    cluster.heartbeat_tick();
    for left in [MAX_EXPIRED_PER_ENTRY + 1, 1, 0] {
        cluster.continue_expiring(); // not applied yet: nothing to do
        confirm(&mut cluster);
        assert_eq!(cluster.kv_store.len(), left);
        cluster.continue_expiring();
    }
    assert_eq!(cluster.log.last_index(), 4, "three entries, and no more");
    assert_eq!(cluster.kv_store.keys_expired(), keys as u64);
}

#[test]
fn only_a_settled_leader_that_is_staying_logs_it() {
    let dir = TestDir::new();
    let mut follower = build_cluster(&dir, &[2, 3]);
    hold(&mut follower, ["a".into()], LONG_AGO);
    assert!(!follower.log_expired_keys());
    assert_eq!(follower.log.last_index(), 0);

    // Its own no-op is not applied yet.
    follower.persistent.current_term = 1;
    follower.become_leader();
    assert!(!follower.log_expired_keys());
    confirm(&mut follower);
    let mut leader = follower;
    assert!(leader.begin_handover());
    assert!(!leader.log_expired_keys());
    leader.handover = None;
    assert!(leader.log_expired_keys());
}

/// An entry lost with an earlier leadership must not keep the next one waiting for it.
#[test]
fn a_node_that_leads_again_starts_afresh() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    hold(&mut cluster, ["a".into()], LONG_AGO);
    for _ in 0..3 {
        cluster.handle_client_command(put_command("x", "1"));
    }
    cluster.heartbeat_tick(); // at index 5, never confirmed
    assert!(is_expiry(&cluster, 5));
    cluster.step_down(2);
    // The leader of term 2 replaces everything after the no-op, and commits it.
    cluster.handle_rpc(
        2,
        append_request_committing(2, 2, 1, 1, vec![entry(2, 2, "y")], 2),
    );
    cluster.apply_committed_entries();
    cluster.step_down(3);
    cluster.become_leader(); // no-op at index 3
    let ack = append_ack(3, cluster.heartbeat_seq, true, 3);
    cluster.handle_rpc(2, ack);
    cluster.apply_committed_entries();
    assert!(cluster.log_expired_keys());
    assert!(is_expiry(&cluster, 4));
}

#[test]
fn a_cluster_of_one_removes_them_too() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[]);
    cluster.begin_election();
    cluster.apply_committed_entries();
    hold(&mut cluster, ["a".into()], LONG_AGO);
    cluster.heartbeat_tick();
    cluster.apply_committed_entries();
    assert!(cluster.kv_store.is_empty());
}
