//! Linearizable reads (ReadIndex) against real multi-node clusters.
//!
//! A read must never return a value older than a write the client has already been
//! told succeeded, even when the node answering it is a leader that has just been
//! cut off from the cluster or has only just been elected.

mod common;

use common::{TestCluster, ELECTION_WAIT};
use node::cluster::{ClientCommandResult, QueryResult};
use node::config::ReadMode;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// A minimal HTTP/1.1 client over a raw socket (no extra dependencies).
/// Returns (status code, response body).
async fn http(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("server should accept connections");
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();

    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("no status line in response: {text:?}"));
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

fn applied(result: &ClientCommandResult) -> bool {
    matches!(result, ClientCommandResult::Applied(_))
}

#[tokio::test]
async fn a_read_returns_the_latest_committed_write() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;

    assert!(applied(&cluster.put(leader, "k", "v1").await));
    assert!(
        matches!(cluster.get(leader, "k").await, QueryResult::Value(Some(v)) if v == b"v1".to_vec())
    );

    assert!(applied(&cluster.put(leader, "k", "v2").await));
    assert!(
        matches!(cluster.get(leader, "k").await, QueryResult::Value(Some(v)) if v == b"v2".to_vec())
    );

    assert!(matches!(
        cluster.get(leader, "never-written").await,
        QueryResult::Value(None)
    ));
}

/// A node that was elected a moment ago has not yet learned what the previous
/// leader committed. A read sent the instant it becomes leader must still see the
/// committed write: the read waits for the new leader's first commit instead of
/// answering from a state machine that has not caught up.
#[tokio::test]
async fn a_read_on_a_freshly_elected_leader_still_sees_earlier_committed_writes() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let old_leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    assert!(applied(
        &cluster.put(old_leader, "critical", "committed").await
    ));

    cluster.crash(old_leader).await;
    let new_leader = cluster.wait_for_leader(ELECTION_WAIT).await;

    // No sleep: ask the very moment the new leader reports itself leader.
    match cluster.get(new_leader, "critical").await {
        QueryResult::Value(Some(v)) => assert_eq!(v, b"committed".to_vec()),
        other => panic!("a committed write must be visible on the new leader, got {other:?}"),
    }
}

/// Writes and reads interleaved across a leader failure: every read must return
/// at least the last write that was acknowledged, never an older value.
#[tokio::test]
async fn reads_never_go_backwards_across_a_leader_change() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let mut leader = cluster.wait_for_leader(ELECTION_WAIT).await;

    for round in 1..=12u64 {
        if round == 6 {
            cluster.crash(leader).await;
            leader = cluster.wait_for_leader(ELECTION_WAIT).await;
        }

        let result = cluster.put(leader, "counter", &round.to_string()).await;
        assert!(
            applied(&result),
            "round {round}: write should apply, got {result:?}"
        );
        let last_acknowledged = round;

        match cluster.get(leader, "counter").await {
            QueryResult::Value(Some(bytes)) => {
                let seen: u64 = String::from_utf8(bytes).unwrap().parse().unwrap();
                assert!(
                    seen >= last_acknowledged,
                    "round {round}: read returned {seen} after {last_acknowledged} was acknowledged"
                );
            }
            other => panic!("round {round}: expected a value, got {other:?}"),
        }
    }
}

/// The scenario ReadIndex exists for. A leader that has been cut off from the
/// majority cannot prove it is still the leader, so it must not answer from its
/// own state (which a newer leader may already have overwritten). It answers
/// "not the leader" so the client tries elsewhere.
#[tokio::test]
async fn a_cut_off_leader_redirects_reads_instead_of_answering_from_stale_state() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    assert!(applied(&cluster.put(leader, "k", "old-value").await));
    // A deadline far beyond the test: any answer comes from the protocol, not a timer.
    let addr = cluster.serve_http(leader, Duration::from_secs(60)).await;

    // Sanity: while connected, the read returns the value.
    let (status, body) = http(addr, "GET", "/kv/k", None).await;
    assert_eq!(status, 200);
    assert!(body.contains("\"value\":\"old-value\""), "{body}");

    cluster.isolate(leader);

    let started = Instant::now();
    let (status, body) = tokio::time::timeout(ELECTION_WAIT, http(addr, "GET", "/kv/k", None))
        .await
        .expect("the read must be answered, not left hanging");

    assert_eq!(status, 200, "{body}");
    assert!(
        body.contains("\"is_leader\":false"),
        "must redirect, got {body}"
    );
    assert!(
        !body.contains("old-value"),
        "must not leak possibly stale state: {body}"
    );
    // Answered once check-quorum deposed it, about an election timeout after the cut, not
    // at the request deadline a minute away.
    assert!(
        started.elapsed() < common::several_election_timeouts(),
        "took {:?}",
        started.elapsed()
    );
}

/// The opt-out: with `QUORUM_LOCAL_READS=true` the same cut-off leader keeps
/// answering from local state straight away. Faster, and exactly the behaviour
/// that can return stale data, which is why it is not the default.
#[tokio::test]
async fn local_read_mode_still_answers_from_a_cut_off_leader() {
    let cluster = TestCluster::start_with_read_mode(&[1, 2, 3], ReadMode::Local);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    assert!(applied(&cluster.put(leader, "k", "local").await));
    let addr = cluster.serve_http(leader, Duration::from_secs(60)).await;

    cluster.isolate(leader);

    let (status, body) = http(addr, "GET", "/kv/k", None).await;

    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"value\":\"local\""), "{body}");
    // Still the leader when it answered, and cut off from everyone: so it answered from
    // its own state without any round to the others, which could not have succeeded.
    // (A timing bound would only add noise: on a busy machine even a local answer can
    // take a few hundred milliseconds.)
    assert!(body.contains("\"is_leader\":true"), "{body}");
}

/// A cluster whose followers answer reads too, its leader and one follower.
async fn with_follower_reads() -> (TestCluster, u32, u32) {
    let cluster = TestCluster::start_with_read_mode(&[1, 2, 3], ReadMode::AnyNode);
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    let follower = [1, 2, 3].into_iter().find(|&id| id != leader).unwrap();
    assert!(applied(&cluster.put(leader, "warmup", "1").await));
    cluster
        .wait_until(ELECTION_WAIT, "the follower to know its leader", |c| {
            c.snapshot(follower).leader_hint == Some(leader)
        })
        .await;
    (cluster, leader, follower)
}

/// Every read starts after the write before it was acknowledged, so it must see it, even
/// though the follower asked may not have heard that it is committed.
#[tokio::test]
async fn a_follower_that_answers_reads_always_returns_the_latest_write() {
    let (cluster, leader, follower) = with_follower_reads().await;
    for i in 0..50 {
        let written = i.to_string();
        assert!(applied(&cluster.put(leader, "k", &written).await));
        match cluster.get(follower, "k").await {
            QueryResult::FollowerValue(value) => assert_eq!(value, Some(written.into_bytes())),
            other => panic!("the follower should answer, got {other:?}"),
        }
    }
    assert_eq!(cluster.snapshot(follower).follower_reads, 50);
}

#[tokio::test]
async fn a_followers_answer_over_http_says_where_it_comes_from() {
    let (cluster, leader, follower) = with_follower_reads().await;
    assert!(applied(&cluster.put(leader, "k", "v").await));
    let addr = cluster.serve_http(follower, Duration::from_secs(5)).await;

    let answer = get(addr, "k", "application/json").await;
    assert!(answer.contains("quorum-answered-by: follower"), "{answer}");
    for part in [
        "\"answered\":true",
        "\"is_leader\":false",
        "\"value\":\"v\"",
    ] {
        assert!(answer.contains(part), "{answer}");
    }

    let answer = get(addr, "k", "application/octet-stream").await;
    assert!(answer.contains("quorum-answered-by: follower"), "{answer}");
    assert!(answer.ends_with("\r\n\r\nv"), "{answer}");
    let missing = get(addr, "missing", "application/octet-stream").await;
    assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
    assert!(
        missing.contains("quorum-answered-by: follower"),
        "{missing}"
    );

    // The leader's own answers do not carry the header.
    let addr = cluster.serve_http(leader, Duration::from_secs(5)).await;
    let answer = get(addr, "k", "application/json").await;
    assert!(answer.contains("\"is_leader\":true"), "{answer}");
    assert!(!answer.contains("quorum-answered-by"), "{answer}");
}

/// The whole answer to a read, head and body.
async fn get(addr: SocketAddr, key: &str, accept: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /kv/{key} HTTP/1.1\r\nHost: x\r\nAccept: {accept}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

#[tokio::test]
async fn a_cut_off_follower_redirects_reads_instead_of_answering_from_stale_state() {
    let (cluster, leader, follower) = with_follower_reads().await;
    assert!(applied(&cluster.put(leader, "k", "old").await));
    cluster.isolate(follower);
    assert!(applied(&cluster.put(leader, "k", "new").await));
    let answer = tokio::time::timeout(ELECTION_WAIT, cluster.get(follower, "k"))
        .await
        .expect("the read must be answered, not left hanging");
    assert!(
        matches!(answer, QueryResult::NotLeader { .. }),
        "{answer:?}"
    );
}
