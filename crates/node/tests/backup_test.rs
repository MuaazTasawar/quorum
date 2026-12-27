//! Backup and restore end to end: a backup downloaded over HTTP from a running cluster, checked
//! and restored with the real `node` program, and a new cluster started from it.

mod common;

use common::TestCluster;
use node::auth::{Auth, Role};
use node::cluster::{ClientCommandResult, QueryResult};
use raft_core::NodeId;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SETTLE: Duration = common::ELECTION_WAIT;
const TIMEOUT: Duration = Duration::from_secs(3);

struct Reply {
    status: u16,
    headers: String,
    body: Vec<u8>,
}

impl Reply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.lines().find_map(|line| {
            let (n, value) = line.split_once(':')?;
            n.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }
}

async fn ask_for_backup(addr: SocketAddr, token: Option<&str>) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let auth = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
    let request =
        format!("GET /admin/backup HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{auth}\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    stream
}

async fn download(addr: SocketAddr, token: Option<&str>) -> Reply {
    let mut raw = Vec::new();
    ask_for_backup(addr, token)
        .await
        .read_to_end(&mut raw)
        .await
        .unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let headers = String::from_utf8_lossy(&raw[..split]).to_string();
    Reply {
        status: headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        headers,
        body: raw[split + 4..].to_vec(),
    }
}

/// Runs the real program as node `id` of a cluster of `ids`.
fn node_program(id: NodeId, ids: &[NodeId], dir: &Path, args: &[&str]) -> Output {
    let peers: Vec<String> = ids
        .iter()
        .filter(|&&p| p != id)
        .map(|p| format!("{p}=node{p}:7000"))
        .collect();
    Command::new(env!("CARGO_BIN_EXE_node"))
        .args(args)
        .env("QUORUM_NODE_ID", id.to_string())
        .env("QUORUM_PEERS", peers.join(","))
        .env("QUORUM_STORAGE_DIR", dir)
        .env_remove("QUORUM_JOIN")
        .output()
        .unwrap()
}

/// What the program printed, stdout and stderr together.
fn said(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string() + &String::from_utf8_lossy(&output.stderr)
}

fn save(cluster: &TestCluster, bytes: &[u8]) -> PathBuf {
    let path = cluster.node_dir(1).with_file_name("the backup.snap");
    std::fs::write(&path, bytes).unwrap();
    path
}

async fn value(cluster: &TestCluster, leader: NodeId, key: &str) -> Option<Vec<u8>> {
    match cluster.try_query(leader, key).unwrap().await.unwrap() {
        QueryResult::Value(value) => value,
        other => panic!("not an answer: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_under_load_holds_every_acknowledged_write_and_brings_up_a_new_cluster() {
    let ids = [1, 2, 3];
    // Snapshots are frequent, so that the backup meets them.
    let mut cluster = TestCluster::start_with_snapshots(&ids, 50, 10);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let addr = cluster.serve_http(leader, TIMEOUT).await;

    let (acknowledged, stop) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let cluster_ref = &cluster;
    let writer = async {
        let mut n = 0;
        while !stop.load(Ordering::SeqCst) {
            match cluster_ref
                .put(leader, &format!("k{n}"), &n.to_string())
                .await
            {
                ClientCommandResult::Applied(_) => acknowledged.store(n + 1, Ordering::SeqCst),
                other => panic!("{other:?}"),
            }
            n += 1;
        }
        n
    };
    let backup = async {
        while acknowledged.load(Ordering::SeqCst) < 300 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let promised = acknowledged.load(Ordering::SeqCst);
        let reply = download(addr, None).await;
        // It carried on writing meanwhile, and does so afterwards.
        let after = acknowledged.load(Ordering::SeqCst);
        while acknowledged.load(Ordering::SeqCst) < after + 50 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stop.store(true, Ordering::SeqCst);
        (promised, reply)
    };
    let (written, (promised, reply)) = tokio::join!(writer, backup);

    assert_eq!(reply.status, 200);
    let length = reply.header("content-length").unwrap();
    assert_eq!(length, reply.body.len().to_string());
    let index: u64 = reply
        .header("quorum-backup-index")
        .unwrap()
        .parse()
        .unwrap();
    assert!(index >= promised);
    let file = save(&cluster, &reply.body);

    let checked = node_program(
        1,
        &ids,
        &cluster.node_dir(9),
        &["check-backup", file.to_str().unwrap()],
    );
    assert!(checked.status.success(), "{}", said(&checked));
    assert!(
        said(&checked).contains(&format!("index {index},")),
        "{}",
        said(&checked)
    );

    // The old cluster is lost with all its disks.
    for id in ids {
        cluster.crash(id).await;
        std::fs::remove_dir_all(cluster.node_dir(id)).unwrap();
    }
    for id in ids {
        let restored = node_program(
            id,
            &ids,
            &cluster.node_dir(id),
            &["restore", file.to_str().unwrap()],
        );
        assert!(restored.status.success(), "{}", said(&restored));
    }
    for id in ids {
        cluster.restart(id).await;
    }
    let leader = cluster.wait_for_leader(SETTLE).await;
    for n in 0..promised {
        assert_eq!(
            value(&cluster, leader, &format!("k{n}")).await,
            Some(n.to_string().into_bytes()),
            "k{n} of {promised} was acknowledged before the backup"
        );
    }
    let last = format!("k{}", written - 1);
    assert_eq!(value(&cluster, leader, &last).await, None);

    // It works like any cluster: takes writes, and keeps them through a lost leader.
    let put = cluster.put(leader, "new", "1").await;
    assert!(matches!(put, ClientCommandResult::Applied(_)), "{put:?}");
    cluster.crash(leader).await;
    let next = cluster.wait_for_leader(SETTLE).await;
    assert_eq!(value(&cluster, next, "new").await, Some(b"1".to_vec()));
    assert_eq!(value(&cluster, next, "k0").await, Some(b"0".to_vec()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_node_started_beside_the_restored_ones_takes_over_their_state() {
    let ids = [1, 2, 3];
    let mut cluster = TestCluster::start(&ids);
    let leader = cluster.wait_for_leader(SETTLE).await;
    cluster.put(leader, "k", "backed up").await;
    let reply = download(cluster.serve_http(leader, TIMEOUT).await, None).await;
    let file = save(&cluster, &reply.body);
    // The old cluster goes on, under another leader in a later term.
    cluster.crash(leader).await;
    let first = leader;
    let leader = cluster.wait_for_leader(SETTLE).await;
    cluster.restart(first).await;
    for n in 0..20 {
        cluster.put(leader, "k", &format!("later {n}")).await;
    }
    for id in ids {
        cluster.crash(id).await;
    }
    // Two nodes are restored. The third, the last leader, is forgotten: its log goes
    // further than the backup and is from a later term.
    for id in ids.into_iter().filter(|&id| id != leader) {
        std::fs::remove_dir_all(cluster.node_dir(id)).unwrap();
        let args = ["restore", file.to_str().unwrap()];
        let restored = node_program(id, &ids, &cluster.node_dir(id), &args);
        assert!(restored.status.success(), "{}", said(&restored));
    }
    cluster.restart(leader).await;
    tokio::time::sleep(common::longest_election_timeout()).await;
    for id in ids.into_iter().filter(|&id| id != leader) {
        cluster.restart(id).await;
    }

    let elected = cluster.wait_for_leader(SETTLE).await;
    assert_ne!(elected, leader, "a node with the old data must not lead");
    assert_eq!(
        value(&cluster, elected, "k").await,
        Some(b"backed up".to_vec())
    );
    cluster
        .wait_until(SETTLE, "the old node is sent the restored state", |c| {
            c.snapshot(leader).snapshots_installed == 1
                && c.snapshot(leader).last_applied == c.snapshot(elected).last_applied
        })
        .await;
}

#[tokio::test]
async fn a_follower_names_the_leader_and_a_backup_needs_the_admin_role() {
    const WRITE: &str = "write-token-0123456789abcdef";
    const ADMIN: &str = "admin-token-0123456789abcdef";
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let follower = cluster
        .live_ids()
        .into_iter()
        .find(|&i| i != leader)
        .unwrap();
    cluster
        .wait_until(SETTLE, "the follower knows the leader", |c| {
            c.snapshot(follower).leader_hint == Some(leader)
        })
        .await;
    let reply = download(cluster.serve_http(follower, TIMEOUT).await, None).await;
    assert_eq!(reply.status, 421);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["leader_hint"], leader);

    let auth = Auth::from_entries(vec![
        (Role::Write, WRITE.into()),
        (Role::Admin, ADMIN.into()),
    ])
    .unwrap();
    let addr = cluster.serve_http_with_auth(leader, TIMEOUT, auth).await;
    assert_eq!(download(addr, None).await.status, 401);
    assert_eq!(download(addr, Some(WRITE)).await.status, 403);
    assert_eq!(download(addr, Some(ADMIN)).await.status, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_that_breaks_off_frees_the_way_for_the_next() {
    let cluster = TestCluster::start(&[1]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let megabyte = "x".repeat(1 << 20);
    for n in 0..40 {
        cluster.put(leader, &format!("k{n}"), &megabyte).await;
    }
    let addr = cluster.serve_http(leader, TIMEOUT).await;

    // Takes the beginning, then nothing: more is left than fits in the buffers on the way.
    let mut slow = ask_for_backup(addr, None).await;
    slow.read_exact(&mut [0u8; 1000]).await.unwrap();
    let busy = download(addr, None).await;
    assert_eq!(busy.status, 409);
    drop(slow);

    let mut left = 100;
    loop {
        let reply = download(addr, None).await;
        if reply.status == 200 {
            assert!(reply.body.len() > 40 << 20);
            break;
        }
        assert_eq!(reply.status, 409);
        left -= 1;
        assert!(left > 0, "the abandoned backup is still in the way");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    cluster
        .wait_until(SETTLE, "no backup file is left behind", |c| {
            std::fs::read_dir(c.node_dir(leader)).unwrap().all(|e| {
                !e.unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("backup")
            })
        })
        .await;
}

#[tokio::test]
async fn without_a_majority_there_is_no_backup() {
    let mut cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let addr = cluster.serve_http(leader, Duration::from_millis(500)).await;
    for id in cluster.live_ids().into_iter().filter(|&id| id != leader) {
        cluster.crash(id).await;
    }
    let status = download(addr, None).await.status;
    assert!(status == 504 || status == 421, "{status}");
}

#[test]
fn the_program_refuses_what_it_should_and_never_starts_a_node_instead() {
    let dir = std::env::temp_dir().join(format!("quorum-restore-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (file, data) = (dir.join("b.snap"), dir.join("data"));
    let path = file.to_str().unwrap();
    let run = |args: &[&str]| node_program(1, &[1], &data, args);

    std::fs::write(&file, b"not a backup").unwrap();
    for args in [&["check-backup", path][..], &["restore", path], &["backup"]] {
        let output = run(args);
        assert!(!output.status.success(), "{args:?}: {}", said(&output));
    }
    assert!(!data.exists());

    let metadata = storage::SnapshotMetadata {
        last_included_index: 1,
        last_included_term: 1,
        membership: raft_core::Membership::of_ids([1]),
    };
    storage::save_snapshot(&file, metadata, &storage::KvStore::new()).unwrap();
    let first = run(&["restore", path]);
    assert!(first.status.success(), "{}", said(&first));
    assert!(
        said(&first).contains("cluster of its own"),
        "{}",
        said(&first)
    );
    let second = run(&["restore", path]);
    assert!(!second.status.success());
    assert!(said(&second).contains("already holds"), "{}", said(&second));

    let joining = Command::new(env!("CARGO_BIN_EXE_node"))
        .args(["restore", path])
        .env("QUORUM_NODE_ID", "4")
        .env("QUORUM_PEERS", "1=one:7000")
        .env("QUORUM_JOIN", "true")
        .env("QUORUM_STORAGE_DIR", dir.join("other"))
        .output()
        .unwrap();
    assert!(!joining.status.success());
    assert!(said(&joining).contains("QUORUM_JOIN"), "{}", said(&joining));
    let _ = std::fs::remove_dir_all(&dir);
}
