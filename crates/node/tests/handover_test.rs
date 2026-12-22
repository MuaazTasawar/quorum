//! A leader that is asked to stop hands leadership over to a follower first (Raft
//! dissertation §3.10), so the cluster changes leader in one round of votes instead of
//! waiting out an election timeout, and no write is left with an unknown outcome.

mod common;

use common::{longest_election_timeout, real_time_elections, TestCluster, ELECTION_WAIT};
use node::cluster::ClientCommandResult;
use std::time::{Duration, Instant};

#[tokio::test]
async fn a_stopping_leader_hands_over_faster_than_an_election_timeout() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    for i in 0..20 {
        let result = cluster.put(leader, &format!("k{i}"), "v").await;
        assert!(
            matches!(result, ClientCommandResult::Applied(_)),
            "{result:?}"
        );
    }
    let elections_before: u64 = cluster
        .live_ids()
        .iter()
        .filter(|&&id| id != leader)
        .map(|&id| cluster.snapshot(id).leader_elections_won)
        .sum();

    let started = Instant::now();
    cluster.stop(leader).await;
    let others: Vec<_> = cluster.live_ids();
    let new_leader = cluster.wait_for_leader_among(&others, ELECTION_WAIT).await;
    let took = started.elapsed();

    assert_ne!(new_leader, leader);
    // Without a handover no follower even starts to campaign before the shortest timeout.
    assert!(
        took < real_time_elections().min,
        "the new leader took {took:?}; the shortest election timeout is {:?}",
        real_time_elections().min
    );
    let elections_after: u64 = others
        .iter()
        .map(|&id| cluster.snapshot(id).leader_elections_won)
        .sum();
    assert_eq!(
        elections_after,
        elections_before + 1,
        "one election, no rivals"
    );

    // Everything written before is still there, and the new leader takes writes.
    let result = cluster.put(new_leader, "after", "v").await;
    assert!(
        matches!(result, ClientCommandResult::Applied(_)),
        "{result:?}"
    );
    for i in 0..20 {
        match cluster.get(new_leader, &format!("k{i}")).await {
            node::cluster::QueryResult::Value(Some(v)) => assert_eq!(v, b"v"),
            other => panic!("k{i}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn writes_racing_a_handover_are_applied_or_sent_on_never_left_unknown() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;

    // Many writes in flight at the moment the leader is told to stop.
    let mut in_flight = Vec::new();
    for i in 0..200 {
        in_flight.push((i, cluster.submit(leader, &format!("w{i}"), "v").await));
    }
    cluster.stop(leader).await;

    let mut applied = Vec::new();
    let mut redirected = 0;
    for (i, receiver) in in_flight {
        match receiver.await {
            Ok(ClientCommandResult::Applied(_)) => applied.push(i),
            Ok(ClientCommandResult::NotLeader { .. }) => redirected += 1,
            other => panic!("write w{i}: {other:?}"),
        }
    }
    assert!(!applied.is_empty(), "some writes should have been applied");

    let others = cluster.live_ids();
    let new_leader = cluster.wait_for_leader_among(&others, ELECTION_WAIT).await;
    for i in applied {
        match cluster.get(new_leader, &format!("w{i}")).await {
            node::cluster::QueryResult::Value(Some(_)) => {}
            other => panic!("acknowledged write w{i} is missing: {other:?}"),
        }
    }
    eprintln!("redirected {redirected}");
}

#[tokio::test]
async fn a_stopping_follower_stops_at_once() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    let follower = cluster
        .live_ids()
        .into_iter()
        .find(|&id| id != leader)
        .unwrap();

    let started = Instant::now();
    cluster.stop(follower).await;
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(cluster.leaders(), vec![leader]);
}

#[tokio::test]
async fn a_leader_that_cannot_reach_its_followers_still_stops_within_an_election_timeout() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    // Cut off just now: it still counts its followers as live, so it picks one, and then
    // waits for an answer that never comes.
    cluster.isolate(leader);

    let started = Instant::now();
    cluster.stop(leader).await;
    let took = started.elapsed();
    assert!(
        took <= longest_election_timeout() + Duration::from_millis(500),
        "{took:?}"
    );
}
