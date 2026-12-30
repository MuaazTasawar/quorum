//! Raising the cluster version once every node supports the next one.

use super::membership::*;
use super::*;
use storage::{Persistence, CLUSTER_VERSION};

fn hello(cluster: &mut Cluster, node_id: NodeId, supports: u32, allows: u32) {
    let hello = RpcMessage::Hello {
        node_id,
        supports,
        allows,
    };
    cluster.handle_rpc(node_id, hello);
}

/// Everyone in `ids` stores everything the leader has, and it applies what that commits.
fn confirm(cluster: &mut Cluster, ids: &[NodeId]) {
    for &id in ids {
        let (seq, last) = (cluster.heartbeat_seq, cluster.log.last_index());
        cluster.handle_rpc(id, append_ack(1, seq, true, last));
    }
    cluster.apply_committed_entries();
}

fn raises_to(cluster: &Cluster, index: u64) -> Option<u32> {
    let entry = cluster.log.get(index)?;
    match Command::decode(&entry.command).unwrap() {
        Command::RaiseVersion { version } => Some(version),
        _ => None,
    }
}

#[test]
fn the_version_is_raised_once_every_member_supports_it() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    confirm(&mut cluster, &[2, 3]);
    cluster.heartbeat_tick();
    hello(&mut cluster, 2, CLUSTER_VERSION, CLUSTER_VERSION);
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 1, "node 3 has not said yet");
    hello(&mut cluster, 3, 0, 0); // it still runs Phase 60
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 1);

    // It is stopped and comes back with this build.
    hello(&mut cluster, 3, CLUSTER_VERSION, CLUSTER_VERSION);
    cluster.heartbeat_tick();
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 2, "one entry is enough");
    assert_eq!(raises_to(&cluster, 2), Some(CLUSTER_VERSION));
    assert_eq!(cluster.kv_store.cluster_version(), 0, "not committed yet");
    confirm(&mut cluster, &[2]);
    assert_eq!(cluster.kv_store.cluster_version(), CLUSTER_VERSION);
    cluster.heartbeat_tick();
    assert_eq!(cluster.log.last_index(), 2, "and not again");

    // Published for the operator.
    let published = cluster.snapshot_tx.subscribe();
    cluster.publish_snapshot();
    let status = published.borrow().clone();
    assert_eq!(status.cluster_version, CLUSTER_VERSION);
    assert_eq!(status.supported_cluster_version, CLUSTER_VERSION);
    let allowed = status.peers.iter().map(|p| p.allows_cluster_version);
    assert_eq!(allowed.collect::<Vec<_>>(), [Some(CLUSTER_VERSION); 2]);
}

#[test]
fn one_operator_can_hold_the_version_back() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    confirm(&mut cluster, &[2, 3]);
    hello(&mut cluster, 2, CLUSTER_VERSION, CLUSTER_VERSION);
    hello(&mut cluster, 3, CLUSTER_VERSION, 0);
    assert!(!cluster.log_higher_version(), "node 3 does not agree");
    hello(&mut cluster, 3, 0, CLUSTER_VERSION);
    assert!(!cluster.log_higher_version(), "it could not read it");

    hello(&mut cluster, 3, CLUSTER_VERSION, CLUSTER_VERSION);
    cluster.config.max_cluster_version = 0;
    assert!(!cluster.log_higher_version(), "nor does this node");
    cluster.config.max_cluster_version = CLUSTER_VERSION;
    assert!(cluster.log_higher_version());
}

#[test]
fn nodes_that_support_more_than_this_one_do_not_raise_it_beyond_that() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    confirm(&mut cluster, &[2, 3]);
    hello(&mut cluster, 2, CLUSTER_VERSION + 1, CLUSTER_VERSION + 1);
    hello(&mut cluster, 3, CLUSTER_VERSION + 5, CLUSTER_VERSION + 5);
    assert!(cluster.log_higher_version());
    assert_eq!(raises_to(&cluster, 2), Some(CLUSTER_VERSION));
}

/// A node that is down may come back with the build it had before.
#[test]
fn a_silent_member_holds_the_version_back() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir); // node 3 has never answered this leader
    hello(&mut cluster, 2, CLUSTER_VERSION, CLUSTER_VERSION);
    hello(&mut cluster, 3, CLUSTER_VERSION, CLUSTER_VERSION);
    assert!(!cluster.log_higher_version());
    confirm(&mut cluster, &[3]);
    age_all_acks(&mut cluster);
    confirm(&mut cluster, &[2]);
    assert!(!cluster.log_higher_version(), "node 3 is silent now");
    confirm(&mut cluster, &[3]);
    assert!(cluster.log_higher_version());
}

#[test]
fn only_a_settled_leader_that_is_staying_raises_it() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    for id in [2, 3] {
        hello(&mut cluster, id, CLUSTER_VERSION, CLUSTER_VERSION);
    }
    assert!(!cluster.log_higher_version(), "a follower");
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    for id in [2, 3] {
        let seen = append_ack(1, cluster.heartbeat_seq, true, 0);
        cluster.handle_rpc(id, seen);
    }
    assert!(!cluster.log_higher_version(), "its no-op is not applied");
    confirm(&mut cluster, &[2, 3]);
    assert!(cluster.begin_handover());
    assert!(!cluster.log_higher_version(), "it is handing over");
    cluster.handover = None;
    cluster.volatile.role = Role::Follower;
    assert!(!cluster.log_higher_version(), "it leads no more");
    cluster.volatile.role = Role::Leader;
    assert!(cluster.log_higher_version());
}

#[test]
fn a_node_that_is_joining_counts_too_and_an_old_one_is_refused() {
    let dir = TestDir::new();
    let (mut cluster, _outputs, _connections) = make_cluster_recording(dir.path(), &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader();
    confirm(&mut cluster, &[2, 3]);
    for id in [2, 3] {
        hello(&mut cluster, id, CLUSTER_VERSION, CLUSTER_VERSION);
    }
    // While an old node is being added, the version stays: it could not read what follows.
    hello(&mut cluster, 4, 0, 0);
    let receiver = request_change(&mut cluster, add(4));
    assert!(cluster.learners.contains_key(&4), "it is welcome so far");
    confirm(&mut cluster, &[2, 3]);
    assert!(!cluster.log_higher_version());
    drop(receiver); // it is given up
    settle(&mut cluster);
    assert!(cluster.learners.is_empty());

    assert!(cluster.log_higher_version());
    confirm(&mut cluster, &[2, 3]);
    assert_eq!(cluster.kv_store.cluster_version(), CLUSTER_VERSION);
    let receiver = request_change(&mut cluster, add(4));
    assert_eq!(rejected(receiver), AdminRejection::TooOld);
    assert!(cluster.learners.is_empty());

    // One that is only held back can read everything.
    hello(&mut cluster, 4, CLUSTER_VERSION, 0);
    let _receiver = request_change(&mut cluster, add(4));
    assert!(cluster.learners.contains_key(&4));
}

/// The log of a cluster that has moved on, read by this build.
#[test]
#[should_panic(expected = "is not supported by this build")]
fn a_node_stops_when_the_cluster_moves_on_without_it() {
    let dir = TestDir::new();
    let mut cluster = build_cluster(&dir, &[2, 3]);
    let version = CLUSTER_VERSION + 1;
    let raise = LogEntry {
        term: 1,
        index: 1,
        command: Command::RaiseVersion { version }.encode().unwrap(),
    };
    cluster.handle_rpc(2, append_request_committing(1, 2, 0, 0, vec![raise], 1));
    cluster.apply_committed_entries();
}

#[test]
fn the_version_is_kept_in_the_snapshot_and_over_a_restart() {
    let dir = TestDir::new();
    let mut cluster = settled_leader(&dir);
    confirm(&mut cluster, &[2, 3]);
    for id in [2, 3] {
        hello(&mut cluster, id, CLUSTER_VERSION, CLUSTER_VERSION);
    }
    cluster.config.snapshot_threshold = 2;
    assert!(cluster.log_higher_version());
    confirm(&mut cluster, &[2, 3]);
    settle(&mut cluster);
    assert_eq!(cluster.persistence.snapshot_base(), 2);
    drop(cluster);
    let recovered = Persistence::open(dir.path()).unwrap();
    assert_eq!(recovered.state.cluster_version(), CLUSTER_VERSION);
}
