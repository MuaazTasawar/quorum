//! The client SDK against a real cluster over real HTTP: what a caller actually
//! experiences, including a leader crashing and a leader being cut off mid-write.

mod common;

use client::{ClientConfig, ClientError, Committed, QuorumClient, Transaction};
use common::TestCluster;
use raft_core::NodeId;
use std::collections::HashMap;
use std::time::Duration;

const SETTLE: Duration = common::ELECTION_WAIT;

/// A cluster of three with each node's HTTP API served, and the address map a client needs.
async fn serve(
    cluster: &TestCluster,
    ids: &[NodeId],
    request_timeout: Duration,
    max_value: usize,
) -> HashMap<NodeId, String> {
    let mut map = HashMap::new();
    for &id in ids {
        let addr = cluster
            .serve_http_limited(id, request_timeout, max_value)
            .await;
        map.insert(id, addr.to_string());
    }
    map
}

fn patient() -> ClientConfig {
    ClientConfig {
        request_timeout: Duration::from_secs(5),
        max_attempts: 12,
        initial_backoff: Duration::from_millis(30),
        max_backoff: Duration::from_millis(300),
        retry_unknown_writes: false,
        read_from_any_node: false,
        ..ClientConfig::default()
    }
}

#[tokio::test]
async fn binary_values_and_awkward_keys_round_trip_through_a_real_cluster() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(3), 1000).await;
    let client = QuorumClient::with_config(nodes, patient());

    // Every byte value, including the ones that are not valid UTF-8.
    let blob: Vec<u8> = (0..=255u8).collect();
    client.put_bytes("blob", &blob).await.unwrap();
    assert_eq!(client.get_bytes("blob").await.unwrap(), Some(blob.clone()));
    assert!(matches!(
        client.get("blob").await,
        Err(ClientError::NotUtf8)
    ));

    // Text, the empty value, and a missing key are three different things.
    client.put("text", "héllo 世界").await.unwrap();
    assert_eq!(
        client.get("text").await.unwrap(),
        Some("héllo 世界".to_string())
    );
    client.put("empty", "").await.unwrap();
    assert_eq!(client.get("empty").await.unwrap(), Some(String::new()));
    assert_eq!(client.get("never-written").await.unwrap(), None);

    // Keys with characters that mean something in a URL each name a distinct key.
    let keys = [
        "a?b",
        "a/b",
        "a#b",
        "100%",
        "with space",
        "été",
        "鍵🔑",
        "a+b",
        "a",
        "...",
        "x/..",
    ];
    for key in keys {
        client.put(key, &format!("value-of:{key}")).await.unwrap();
    }
    for key in keys {
        assert_eq!(
            client.get(key).await.unwrap(),
            Some(format!("value-of:{key}")),
            "{key:?}"
        );
    }

    // Delete, and the limits.
    client.delete("text").await.unwrap();
    assert_eq!(client.get("text").await.unwrap(), None);
    client.put_bytes("at-limit", vec![1u8; 1000]).await.unwrap();
    match client
        .put_bytes("too-big", vec![1u8; 1001])
        .await
        .unwrap_err()
    {
        ClientError::Rejected {
            status: 413,
            message,
        } => assert!(message.contains("too large"), "{message}"),
        other => panic!("{other}"),
    }
    assert_eq!(
        client.get("too-big").await.unwrap(),
        None,
        "nothing was stored"
    );
    assert!(matches!(
        client.put("", "v").await,
        Err(ClientError::InvalidKey(_))
    ));
}

#[tokio::test]
async fn the_sdk_keeps_working_when_the_leader_crashes() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(3), 1 << 20).await;
    let client = QuorumClient::with_config(nodes, patient());

    for i in 0..20 {
        client
            .put(&format!("before-{i}"), &format!("v{i}"))
            .await
            .unwrap();
    }
    cluster.crash(leader).await;

    // The first request after the crash may find no leader yet; the client waits it out.
    for i in 0..20 {
        assert_eq!(
            client.get(&format!("before-{i}")).await.unwrap(),
            Some(format!("v{i}")),
            "acknowledged writes survive the leader"
        );
    }
    for i in 0..20 {
        client
            .put(&format!("after-{i}"), &format!("w{i}"))
            .await
            .unwrap();
    }
    assert_eq!(
        client.get("after-19").await.unwrap(),
        Some("w19".to_string())
    );
}

#[tokio::test]
async fn a_write_to_a_leader_that_is_cut_off_is_reported_unknown_and_not_resent() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(2), 1 << 20).await;
    let client = QuorumClient::with_config(nodes, patient());

    // What happens to a write sent to a leader that has just been cut off depends on a
    // race against that leader's own step-down, which no test can fix in advance:
    //
    //   * if the write reaches it while it still believes it leads, it takes the write,
    //     cannot commit it, loses leadership, and cannot say whether the write survived.
    //     The client must report that, and must NOT also send the write elsewhere;
    //   * if it has already stepped down, it redirects, and the client follows the
    //     redirect: an ordinary success.
    //
    // Both are correct. So the write is sent the instant the leader is cut off, and the
    // scenario is repeated until the first case has been seen, checking every attempt.
    let mut saw_unknown = false;
    for attempt in 0..12 {
        client.put(&format!("warmup-{attempt}"), "1").await.unwrap(); // learns the leader
        let leader = cluster.wait_for_leader(SETTLE).await;
        cluster.isolate(leader);

        let key = format!("contested-{attempt}");
        let result = client.put(&key, "first").await;

        cluster.heal();
        cluster
            .wait_until(SETTLE, "one leader again", |c| c.leaders().len() == 1)
            .await;

        match result {
            Err(ClientError::OutcomeUnknown { .. }) => {
                // Unknown really is unknown: the write may have been lost with the cut-off
                // node, or (if that node won the next election) may have survived.
                let now = client.get(&key).await.unwrap();
                assert!(
                    now.is_none() || now.as_deref() == Some("first"),
                    "the key holds {now:?}"
                );
                saw_unknown = true;
                break;
            }
            Ok(()) => {
                // The leader had already stepped down and the client followed the redirect.
                assert_eq!(client.get(&key).await.unwrap(), Some("first".to_string()));
            }
            Err(other) => panic!("attempt {attempt}: unexpected error: {other}"),
        }
    }
    assert!(
        saw_unknown,
        "never caught the leader before it stepped down in 12 attempts"
    );

    // The caller can decide to try again, now that it knows.
    client.put("contested", "second").await.unwrap();
    assert_eq!(
        client.get("contested").await.unwrap(),
        Some("second".to_string())
    );
}

#[tokio::test]
async fn resending_unknown_writes_succeeds_when_the_caller_opts_in() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let old_leader = cluster.wait_for_leader(SETTLE).await;
    let others: Vec<NodeId> = [1, 2, 3]
        .into_iter()
        .filter(|&id| id != old_leader)
        .collect();
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(2), 1 << 20).await;
    let client = QuorumClient::with_config(
        nodes,
        ClientConfig {
            retry_unknown_writes: true,
            ..patient()
        },
    );

    client.put("warmup", "1").await.unwrap();
    cluster.isolate(old_leader);
    cluster.wait_for_leader_among(&others, SETTLE).await;

    // Same situation, but the caller has said that sending the write twice is harmless.
    client.put("idempotent", "v").await.unwrap();
    assert_eq!(
        client.get("idempotent").await.unwrap(),
        Some("v".to_string())
    );
}

#[tokio::test]
async fn membership_can_be_managed_through_the_sdk() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(3), 1 << 20).await;
    let client = QuorumClient::with_config(nodes, patient());
    client.put("k", "v").await.unwrap();

    cluster.start_joiner(4);
    assert_eq!(
        client.add_member(4, "node4:7000").await.unwrap(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(client.members().await.unwrap(), vec![1, 2, 3, 4]);

    // A second add is a conflict the caller is told about, not retried into the ground.
    match client.add_member(4, "node4:7000").await.unwrap_err() {
        ClientError::Rejected {
            status: 409,
            message,
        } => assert!(message.contains("already a member"), "{message}"),
        other => panic!("{other}"),
    }

    assert_eq!(client.remove_member(4).await.unwrap(), vec![1, 2, 3]);
    assert!(matches!(
        client.remove_member(4).await,
        Err(ClientError::Rejected { status: 409, .. })
    ));
    assert_eq!(client.get("k").await.unwrap(), Some("v".to_string()));
}

#[tokio::test]
async fn reads_can_be_spread_over_all_nodes_and_survive_one_going_away() {
    let mut cluster =
        TestCluster::start_with_read_mode(&[1, 2, 3], node::config::ReadMode::AnyNode);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(3), 1000).await;
    let client = QuorumClient::with_config(
        nodes,
        ClientConfig {
            read_from_any_node: true,
            ..patient()
        },
    );
    for i in 0..30 {
        let value = i.to_string();
        client.put("k", &value).await.unwrap();
        assert_eq!(client.get("k").await.unwrap(), Some(value));
        assert_eq!(client.get("missing").await.unwrap(), None);
    }
    let followers: Vec<NodeId> = [1, 2, 3].into_iter().filter(|&id| id != leader).collect();
    for &id in &followers {
        let answered = cluster.snapshot(id).follower_reads;
        assert!(answered >= 15, "node {id} answered only {answered}");
    }

    cluster.crash(followers[0]).await;
    for i in 0..10 {
        let value = format!("later-{i}");
        client.put("k", &value).await.unwrap();
        assert_eq!(client.get("k").await.unwrap(), Some(value));
    }
}

/// Against nodes that do not have the setting on, the option costs nothing but time.
#[tokio::test]
async fn spreading_reads_falls_back_to_the_leader_when_followers_do_not_answer() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(3), 1000).await;
    let client = QuorumClient::with_config(
        nodes,
        ClientConfig {
            read_from_any_node: true,
            ..patient()
        },
    );
    client.put("k", "v").await.unwrap();
    for _ in 0..10 {
        assert_eq!(client.get("k").await.unwrap(), Some("v".to_string()));
    }
}

/// Many clients raise one counter by compare-and-set, while the leader is cut off half way: every
/// raise counts once.
#[tokio::test]
async fn a_counter_raised_by_compare_and_set_loses_and_repeats_nothing() {
    let ids = [1, 2, 3];
    let cluster = TestCluster::start(&ids);
    let old = cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &ids, Duration::from_secs(1), 1024).await;
    const CLIENTS: usize = 4;
    const RAISES: usize = 15;
    let mut tasks = Vec::new();
    for _ in 0..CLIENTS {
        let nodes = nodes.clone();
        tasks.push(tokio::spawn(async move {
            let client = QuorumClient::with_config(nodes, patient());
            client.open_session().await.unwrap();
            for _ in 0..RAISES {
                loop {
                    let current = client.get("n").await.unwrap();
                    let next = current
                        .as_deref()
                        .map_or(0, |n| n.parse::<usize>().unwrap())
                        + 1;
                    let expected = current.as_ref().map(|n| n.as_bytes());
                    if client
                        .compare_and_set("n", expected, next.to_string())
                        .await
                        .unwrap()
                    {
                        break;
                    }
                }
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    cluster.isolate(old);
    for task in tasks {
        task.await.unwrap();
    }
    let client = QuorumClient::with_config(nodes, patient());
    assert_eq!(
        client.get("n").await.unwrap(),
        Some((CLIENTS * RAISES).to_string())
    );
}

#[tokio::test]
async fn a_transaction_through_the_sdk_is_all_or_nothing_and_names_the_key() {
    let ids = [1, 2, 3];
    let cluster = TestCluster::start(&ids);
    cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &ids, Duration::from_secs(2), 1024).await;
    let client = QuorumClient::with_config(nodes, patient());
    let binary = [0u8, 255, 10];
    let made = Transaction::new()
        .if_absent("a \"quoted\" key")
        .put("a \"quoted\" key", binary)
        .put("b", "2");
    assert_eq!(client.commit(made).await.unwrap(), Committed::Yes);
    let refused = Transaction::new()
        .if_value("a \"quoted\" key", binary)
        .if_exists("gone")
        .delete("b");
    assert_eq!(
        client.commit(refused).await.unwrap(),
        Committed::Conflict { key: "gone".into() }
    );
    assert_eq!(client.get("b").await.unwrap().as_deref(), Some("2"));
    let moved = Transaction::new().if_exists("b").delete("b").put("c", "2");
    assert_eq!(client.commit(moved).await.unwrap(), Committed::Yes);
    assert_eq!(client.get("b").await.unwrap(), None);
    assert_eq!(client.get("c").await.unwrap().as_deref(), Some("2"));
}

#[tokio::test]
async fn keys_are_listed_and_expire_through_the_sdk() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    cluster.wait_for_leader(SETTLE).await;
    let nodes = serve(&cluster, &[1, 2, 3], Duration::from_secs(3), 1000).await;
    let client = QuorumClient::with_config(nodes, patient());
    client.open_session().await.unwrap();
    for n in 0..5 {
        client
            .put(&format!("job/{n}"), &n.to_string())
            .await
            .unwrap();
    }
    client.put("other", "x").await.unwrap();
    let first = client.list_page("job/", None, 2).await.unwrap();
    assert_eq!(first.next.as_deref(), Some("job/1"));
    let rest = client.list_page("job/", first.next.as_deref(), 10).await;
    let rest = rest.unwrap();
    assert_eq!((rest.entries.len(), rest.next), (3, None));
    let all = client.list("job/").await.unwrap();
    assert_eq!([first.entries, rest.entries].concat(), all);
    assert_eq!(all[4].value, b"4");

    // A lock that frees itself: the second to ask gets it once the first has let it lapse.
    let take = |who: &str| {
        Transaction::new()
            .if_absent("lock")
            .put_expiring("lock", who, Duration::from_millis(1200))
    };
    assert_eq!(client.commit(take("a")).await.unwrap(), Committed::Yes);
    let started = std::time::Instant::now();
    while client.commit(take("b")).await.unwrap() != Committed::Yes {
        assert!(started.elapsed() < Duration::from_secs(20), "never freed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(started.elapsed() > Duration::from_millis(1000), "too early");
    assert_eq!(client.get("lock").await.unwrap().as_deref(), Some("b"));
}
