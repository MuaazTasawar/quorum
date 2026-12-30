//! The cluster version: raised by itself once every node agrees, whichever node leads, and kept.
//! `scripts/upgrade_drill.py` does the same with a real older build.

mod common;

use common::TestCluster;
use node::cluster::ClientCommandResult;
use std::time::Duration;
use storage::CLUSTER_VERSION;

const SETTLE: Duration = common::ELECTION_WAIT;

fn versions(cluster: &TestCluster) -> Vec<u32> {
    let ids = cluster.live_ids().into_iter();
    ids.map(|id| cluster.snapshot(id).cluster_version).collect()
}

async fn put(cluster: &TestCluster, key: &str) {
    let leader = cluster.wait_for_leader(SETTLE).await;
    let result = cluster.put(leader, key, "v").await;
    assert!(
        matches!(result, ClientCommandResult::Applied(_)),
        "{result:?}"
    );
}

#[tokio::test]
async fn the_version_is_raised_when_the_last_node_agrees_and_never_goes_down() {
    let mut cluster = TestCluster::start_before_an_upgrade(&[1, 2, 3], 5);
    for id in [1, 2, 3] {
        put(&cluster, &format!("before-{id}")).await;
        tokio::time::sleep(2 * common::longest_election_timeout()).await;
        assert_eq!(versions(&cluster), [0, 0, 0], "node {id} does not agree");
        cluster.crash(id).await;
        cluster.set_max_cluster_version(id, CLUSTER_VERSION);
        cluster.restart(id).await;
    }
    let raised = |c: &TestCluster| versions(c) == [CLUSTER_VERSION; 3];
    cluster
        .wait_until(SETTLE, "the version is raised", raised)
        .await;

    // It stays, over snapshots and restarts, even if nobody would agree to it now.
    for n in 0..10 {
        put(&cluster, &format!("after-{n}")).await;
    }
    for id in [1, 2, 3] {
        cluster.crash(id).await;
        cluster.set_max_cluster_version(id, 0);
    }
    for id in [1, 2, 3] {
        cluster.restart(id).await;
    }
    put(&cluster, "last").await;
    cluster
        .wait_until(SETTLE, "the version is known again", raised)
        .await;
}
