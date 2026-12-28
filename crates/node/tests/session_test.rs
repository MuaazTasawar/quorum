//! Client sessions (exactly-once writes): a write sent again with the same session id and
//! number is applied once, however the copies arrive, through a change of leader, a snapshot
//! and a restart of the whole cluster, over HTTP and through the SDK.

mod common;

use client::{ClientConfig, QuorumClient};
use common::TestCluster;
use node::cluster::{ClientCommandResult, QueryResult};
use raft_core::NodeId;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;
use storage::{Check, Command, Expected, Transaction, Write};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SETTLE: Duration = common::ELECTION_WAIT;

fn put(key: &str, value: &str) -> Command {
    Command::Put {
        key: key.into(),
        value: value.as_bytes().to_vec(),
    }
}

fn numbered(client_id: u64, seq: u64, command: Command) -> Command {
    Command::Session {
        client_id,
        seq,
        first_unanswered: seq,
        command: Box::new(command),
    }
}

async fn open_session(cluster: &TestCluster, leader: NodeId) -> u64 {
    match cluster
        .submit_command(leader, Command::RegisterSession)
        .await
    {
        ClientCommandResult::SessionOpened(id) => id,
        other => panic!("expected a session, got {other:?}"),
    }
}

async fn value(cluster: &TestCluster, id: NodeId, key: &str) -> Option<String> {
    match cluster.get(id, key).await {
        QueryResult::Value(v) => v.map(|b| String::from_utf8(b).unwrap()),
        other => panic!("read failed: {other:?}"),
    }
}

#[tokio::test]
async fn a_retried_write_cannot_undo_a_later_one() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let session = open_session(&cluster, leader).await;

    let first = numbered(session, 1, put("k", "old"));
    assert!(matches!(
        cluster.submit_command(leader, first.clone()).await,
        ClientCommandResult::Applied(_)
    ));
    // Someone else writes the key, and then a retried copy of the first write commits.
    assert!(matches!(
        cluster.put(leader, "k", "new").await,
        ClientCommandResult::Applied(_)
    ));
    assert!(matches!(
        cluster.submit_command(leader, first).await,
        ClientCommandResult::Duplicate
    ));
    assert_eq!(value(&cluster, leader, "k").await.as_deref(), Some("new"));
}

#[tokio::test]
async fn sessions_are_ids_every_node_agrees_on_and_unknown_ones_are_refused() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let a = open_session(&cluster, leader).await;
    let b = open_session(&cluster, leader).await;
    assert_ne!(a, b);
    assert!(matches!(
        cluster
            .submit_command(leader, numbered(a.max(b) + 1000, 1, put("k", "v")))
            .await,
        ClientCommandResult::SessionUnknown
    ));
    assert_eq!(value(&cluster, leader, "k").await, None);
}

#[tokio::test]
async fn a_new_leader_still_recognises_a_retry() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let old_leader = cluster.wait_for_leader(SETTLE).await;
    let session = open_session(&cluster, old_leader).await;
    let write = numbered(session, 1, put("k", "once"));
    assert!(matches!(
        cluster.submit_command(old_leader, write.clone()).await,
        ClientCommandResult::Applied(_)
    ));

    // The leader dies before the client hears back; the client retries on the new leader.
    cluster.crash(old_leader).await;
    let others: Vec<NodeId> = [1, 2, 3]
        .into_iter()
        .filter(|&id| id != old_leader)
        .collect();
    let new_leader = cluster.wait_for_leader_among(&others, SETTLE).await;
    cluster.put(new_leader, "k", "after").await;
    assert!(matches!(
        cluster.submit_command(new_leader, write).await,
        ClientCommandResult::Duplicate
    ));
    assert_eq!(
        value(&cluster, new_leader, "k").await.as_deref(),
        Some("after")
    );
}

#[tokio::test]
async fn sessions_survive_a_snapshot_and_a_restart_of_every_node() {
    let mut cluster = TestCluster::start_with_snapshots(&[1, 2, 3], 10, 2);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let session = open_session(&cluster, leader).await;
    let write = numbered(session, 1, put("k", "once"));
    cluster.submit_command(leader, write.clone()).await;
    // Enough writes that every node takes a snapshot and compacts the session away from
    // its log: from now on the session lives only in the snapshot.
    cluster.put_many(leader, 40).await;
    cluster
        .wait_until(SETTLE, "every node to take a snapshot", |c| {
            [1, 2, 3]
                .iter()
                .all(|&id| c.node_dir(id).join(storage::SNAPSHOT_FILE).exists())
        })
        .await;
    cluster.put(leader, "k", "after").await;

    for id in [1, 2, 3] {
        cluster.crash(id).await;
    }
    for id in [1, 2, 3] {
        cluster.restart(id).await;
    }
    let leader = cluster.wait_for_leader(SETTLE).await;
    assert!(matches!(
        cluster.submit_command(leader, write).await,
        ClientCommandResult::Duplicate
    ));
    assert_eq!(value(&cluster, leader, "k").await.as_deref(), Some("after"));
}

fn create(key: &str, value: &str) -> Command {
    Command::Transaction(Transaction {
        checks: vec![Check {
            key: key.into(),
            expected: Expected::Absent,
        }],
        writes: vec![Write {
            key: key.into(),
            value: Some(value.as_bytes().to_vec()),
        }],
    })
}

/// The client may have been told "refused" by one copy while another is still under way. That
/// one must not go through, on whatever node, although its check holds by then.
#[tokio::test]
async fn a_refused_transaction_stays_refused_on_a_new_leader_and_after_a_restart() {
    let mut cluster = TestCluster::start_with_snapshots(&[1, 2, 3], 10, 2);
    let old_leader = cluster.wait_for_leader(SETTLE).await;
    let session = open_session(&cluster, old_leader).await;
    cluster.put(old_leader, "k", "taken").await;
    let refused = numbered(session, 1, create("k", "mine"));
    assert!(matches!(
        cluster.submit_command(old_leader, refused.clone()).await,
        ClientCommandResult::Conflict { failed_check: 0 }
    ));
    cluster
        .submit_command(old_leader, Command::Delete { key: "k".into() })
        .await;

    cluster.crash(old_leader).await;
    let others: Vec<NodeId> = [1, 2, 3]
        .into_iter()
        .filter(|&id| id != old_leader)
        .collect();
    let leader = cluster.wait_for_leader_among(&others, SETTLE).await;
    assert!(matches!(
        cluster.submit_command(leader, refused.clone()).await,
        ClientCommandResult::Conflict { failed_check: 0 }
    ));

    // From now on only the snapshots know.
    cluster.restart(old_leader).await;
    let leader = cluster.wait_for_leader(SETTLE).await;
    cluster.put_many(leader, 40).await;
    cluster
        .wait_until(SETTLE, "every node to take a snapshot", |c| {
            [1, 2, 3].iter().all(|&id| c.snapshot(id).log_base > 10)
        })
        .await;
    for id in [1, 2, 3] {
        cluster.crash(id).await;
    }
    for id in [1, 2, 3] {
        cluster.restart(id).await;
    }
    let leader = cluster.wait_for_leader(SETTLE).await;
    assert!(matches!(
        cluster.submit_command(leader, refused).await,
        ClientCommandResult::Conflict { failed_check: 0 }
    ));
    assert_eq!(value(&cluster, leader, "k").await, None);
    // A new attempt goes through.
    assert!(matches!(
        cluster
            .submit_command(leader, numbered(session, 2, create("k", "mine")))
            .await,
        ClientCommandResult::Applied(_)
    ));
    assert_eq!(value(&cluster, leader, "k").await.as_deref(), Some("mine"));
}

#[tokio::test]
async fn the_http_api_answers_a_retried_transaction_as_it_did_the_first() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let addr = cluster.serve_http(leader, Duration::from_secs(3)).await;
    let id = client_id(&request(addr, "POST", "/sessions", &[], b"").await.body);
    let create = br#"{"checks":[{"key":"k","exists":false}],"writes":[{"key":"k","value":"v"}]}"#;
    let send = |seq: &'static str| {
        let id = id.clone();
        async move {
            let headers = [
                ("Content-Type", "application/json"),
                ("Quorum-Client-Id", id.as_str()),
                ("Quorum-Seq", seq),
            ];
            request(addr, "POST", "/transactions", &headers, create).await
        }
    };
    assert_eq!(send("1").await.status, 200);
    let again = send("1").await;
    assert_eq!(again.status, 200, "{}", again.body);
    assert!(again.body.contains("\"duplicate\":true"), "{}", again.body);
    assert_eq!(send("2").await.status, 409);
    request(addr, "DELETE", "/kv/k", &[], b"").await;
    let again = send("2").await;
    assert_eq!(again.status, 409, "{}", again.body);
    assert!(again.body.contains("\"key\":\"k\""), "{}", again.body);
    assert_eq!(value(&cluster, leader, "k").await, None);
}

fn timed(now_ms: u64, command: Command) -> Command {
    Command::Timed {
        now_ms,
        idle_timeout_ms: 60_000,
        command: Box::new(command),
    }
}

/// Session counts on every live node, in node order.
fn session_counts(cluster: &TestCluster) -> Vec<u64> {
    cluster
        .live_ids()
        .iter()
        .map(|&id| cluster.snapshot(id).client_sessions)
        .collect()
}

#[tokio::test]
async fn idle_sessions_close_alike_on_every_node_through_snapshots_and_restarts() {
    let mut cluster = TestCluster::start_with_snapshots(&[1, 2, 3], 10, 2);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let t0 = 1_700_000_000_000;
    let open = |now| timed(now, Command::RegisterSession);
    let idle = match cluster.submit_command(leader, open(t0)).await {
        ClientCommandResult::SessionOpened(id) => id,
        other => panic!("{other:?}"),
    };
    let busy = match cluster.submit_command(leader, open(t0)).await {
        ClientCommandResult::SessionOpened(id) => id,
        other => panic!("{other:?}"),
    };
    cluster
        .wait_until(SETTLE, "every node to hold both sessions", |c| {
            session_counts(c) == vec![2, 2, 2]
        })
        .await;
    // `busy` is used every 10 s of log time; `idle` never again.
    for seq in 1..=6 {
        let write = timed(t0 + seq * 10_000, numbered(busy, seq, put("k", "v")));
        assert!(matches!(
            cluster.submit_command(leader, write).await,
            ClientCommandResult::Applied(_)
        ));
    }
    // Snapshots and compaction, so the sessions and the clock live in snapshot files.
    cluster.put_many(leader, 30).await;
    cluster
        .wait_until(SETTLE, "every node to take a snapshot", |c| {
            [1, 2, 3]
                .iter()
                .all(|&id| c.node_dir(id).join(storage::SNAPSHOT_FILE).exists())
        })
        .await;
    for id in [1, 2, 3] {
        cluster.crash(id).await;
    }
    for id in [1, 2, 3] {
        cluster.restart(id).await;
    }
    let leader = cluster.wait_for_leader(SETTLE).await;

    // 61 s after its last use, `idle` is gone; `busy` (used 1 s ago) stays.
    let late = timed(t0 + 61_000, numbered(idle, 1, put("k", "late")));
    assert!(matches!(
        cluster.submit_command(leader, late).await,
        ClientCommandResult::SessionUnknown
    ));
    let on_time = timed(t0 + 61_000, numbered(busy, 7, put("k", "on time")));
    assert!(matches!(
        cluster.submit_command(leader, on_time).await,
        ClientCommandResult::Applied(_)
    ));
    cluster
        .wait_until(SETTLE, "every node to keep only the busy session", |c| {
            session_counts(c) == vec![1, 1, 1]
        })
        .await;
    assert!(cluster.snapshot(leader).client_sessions_expired >= 1);
    assert_eq!(
        value(&cluster, leader, "k").await.as_deref(),
        Some("on time")
    );

    // A leader whose clock is behind cannot bring the session back or keep it alive: the
    // cluster's clock stays at its latest, and `busy` closes once that is far enough on.
    let behind = timed(t0, Command::RegisterSession);
    assert!(matches!(
        cluster.submit_command(leader, behind).await,
        ClientCommandResult::SessionOpened(_)
    ));
    let much_later = timed(t0 + 200_000, Command::RegisterSession);
    assert!(matches!(
        cluster.submit_command(leader, much_later).await,
        ClientCommandResult::SessionOpened(_)
    ));
    cluster
        .wait_until(SETTLE, "every node to close the same sessions", |c| {
            session_counts(c) == vec![1, 1, 1]
        })
        .await;
}

// ---- over HTTP -----------------------------------------------------------------------

struct Reply {
    status: u16,
    body: String,
}

async fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Reply {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    Reply {
        status: head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        body: body.to_string(),
    }
}

const RAW: (&str, &str) = ("Content-Type", "application/octet-stream");

fn client_id(body: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(body).unwrap();
    value["client_id"].as_u64().expect(body).to_string()
}

#[tokio::test]
async fn the_http_api_opens_sessions_and_answers_a_retry_as_a_duplicate() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let addr = cluster.serve_http(leader, Duration::from_secs(3)).await;

    let opened = request(addr, "POST", "/sessions", &[], b"").await;
    assert_eq!(opened.status, 200, "{}", opened.body);
    let id = client_id(&opened.body);

    let tagged = [RAW, ("Quorum-Client-Id", id.as_str()), ("Quorum-Seq", "1")];
    let first = request(addr, "PUT", "/kv/k", &tagged, b"old").await;
    assert_eq!(first.status, 200, "{}", first.body);
    assert!(!first.body.contains("duplicate"), "{}", first.body);
    request(addr, "PUT", "/kv/k", &[RAW], b"new").await;
    let again = request(addr, "PUT", "/kv/k", &tagged, b"old").await;
    assert_eq!(again.status, 200, "{}", again.body);
    assert!(again.body.contains("\"applied\":true"), "{}", again.body);
    assert!(again.body.contains("\"duplicate\":true"), "{}", again.body);
    assert_eq!(value(&cluster, leader, "k").await.as_deref(), Some("new"));

    // A DELETE in a session too.
    let delete = [
        ("Quorum-Client-Id", id.as_str()),
        ("Quorum-Seq", "2"),
        ("Quorum-First-Unanswered", "2"),
    ];
    assert_eq!(
        request(addr, "DELETE", "/kv/k", &delete, b"").await.status,
        200
    );
    request(addr, "PUT", "/kv/k", &[RAW], b"back").await;
    let again = request(addr, "DELETE", "/kv/k", &delete, b"").await;
    assert!(again.body.contains("\"duplicate\":true"), "{}", again.body);
    assert_eq!(value(&cluster, leader, "k").await.as_deref(), Some("back"));
}

#[tokio::test]
async fn the_http_api_refuses_bad_or_unknown_sessions_without_applying_anything() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let addr = cluster.serve_http(leader, Duration::from_secs(3)).await;

    let unknown = request(
        addr,
        "PUT",
        "/kv/k",
        &[RAW, ("Quorum-Client-Id", "999999"), ("Quorum-Seq", "1")],
        b"v",
    )
    .await;
    assert_eq!(unknown.status, 410, "{}", unknown.body);
    assert!(
        unknown.body.contains("\"outcome_unknown\":false"),
        "{}",
        unknown.body
    );

    for headers in [
        vec![RAW, ("Quorum-Client-Id", "1")],
        vec![RAW, ("Quorum-Seq", "1")],
        vec![RAW, ("Quorum-Client-Id", "1"), ("Quorum-Seq", "zero")],
        vec![
            RAW,
            ("Quorum-Client-Id", "1"),
            ("Quorum-Seq", "1"),
            ("Quorum-First-Unanswered", "2"),
        ],
    ] {
        let reply = request(addr, "PUT", "/kv/k", &headers, b"v").await;
        assert_eq!(reply.status, 400, "{headers:?}: {}", reply.body);
    }
    assert_eq!(value(&cluster, leader, "k").await, None);

    // A follower points at the leader instead of opening a session.
    let follower = cluster
        .live_ids()
        .into_iter()
        .find(|&id| id != leader)
        .unwrap();
    let faddr = cluster.serve_http(follower, Duration::from_secs(3)).await;
    let reply = request(faddr, "POST", "/sessions", &[], b"").await;
    assert_eq!(reply.status, 200);
    assert!(reply.body.contains("\"is_leader\":false"), "{}", reply.body);
}

// ---- through the SDK -----------------------------------------------------------------

#[tokio::test]
async fn the_sdk_rides_out_a_leader_change_inside_a_session() {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let old_leader = cluster.wait_for_leader(SETTLE).await;
    let mut nodes = HashMap::new();
    for id in [1, 2, 3] {
        nodes.insert(
            id,
            cluster
                .serve_http(id, Duration::from_secs(2))
                .await
                .to_string(),
        );
    }
    let client = QuorumClient::with_config(
        nodes,
        ClientConfig {
            request_timeout: Duration::from_secs(5),
            max_attempts: 20,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(500),
            retry_unknown_writes: false,
            read_from_any_node: false,
            ..ClientConfig::default()
        },
    );
    let id = client.open_session().await.unwrap();
    assert_eq!(client.session_id(), Some(id));
    for i in 0..5 {
        client.put(&format!("k{i}"), "v").await.unwrap();
    }

    // The leader is cut off: the next write times out on it, and the session lets the SDK
    // resend it to the new leader without being asked to.
    cluster.isolate(old_leader);
    let others: Vec<NodeId> = [1, 2, 3].into_iter().filter(|&n| n != old_leader).collect();
    cluster.wait_for_leader_among(&others, SETTLE).await;
    client.put("after", "v").await.unwrap();
    client.delete("k0").await.unwrap();
    assert_eq!(client.get("after").await.unwrap().as_deref(), Some("v"));
    assert_eq!(client.get("k0").await.unwrap(), None);
}
