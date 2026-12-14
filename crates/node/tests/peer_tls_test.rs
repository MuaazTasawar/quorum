//! Mutual TLS on the Raft peer port, through the real `node` binary: three processes that talk
//! to each other only over mutual TLS elect a leader and replicate a write; a node holding a
//! certificate from another CA gets nothing from them; and settings that cannot be used stop
//! the node instead of leaving the peer port in the clear.

mod pki;

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

fn scratch_dir(name: &str) -> PathBuf {
    // Unique per call: tests in one binary run in parallel and must never share a folder.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("quorum-peertls-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A running node whose log lines are collected in the background.
struct Node {
    child: Child,
    api_port: u16,
    log: Arc<Mutex<String>>,
}

impl Node {
    fn log_contains(&self, needle: &str) -> bool {
        self.log.lock().unwrap().contains(needle)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Spec {
    id: u32,
    raft_port: u16,
    api_port: u16,
}

/// Starts node `me` of `all` with the given extra environment.
fn start(me: &Spec, all: &[Spec], dir: &Path, envs: &[(&str, &Path)]) -> Node {
    let peers: Vec<String> = all
        .iter()
        .filter(|s| s.id != me.id)
        .map(|s| format!("{}=127.0.0.1:{}", s.id, s.raft_port))
        .collect();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_node"));
    cmd.env("QUORUM_NODE_ID", me.id.to_string())
        .env("QUORUM_LISTEN_ADDR", format!("127.0.0.1:{}", me.raft_port))
        .env("QUORUM_METRICS_ADDR", format!("127.0.0.1:{}", me.api_port))
        .env("QUORUM_PEERS", peers.join(","))
        .env("QUORUM_STORAGE_DIR", dir.join(format!("n{}", me.id)))
        .env("QUORUM_ELECTION_TIMEOUT_MS", "500")
        .env("RUST_LOG", "info")
        .env_remove("QUORUM_TOKENS_FILE")
        .env_remove("QUORUM_TLS_CERT_FILE")
        .env_remove("QUORUM_TLS_KEY_FILE")
        .env_remove("QUORUM_PEER_TLS_CA_FILE")
        .env_remove("QUORUM_PEER_TLS_CERT_FILE")
        .env_remove("QUORUM_PEER_TLS_KEY_FILE")
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for (name, value) in envs {
        cmd.env(name, value);
    }
    let mut child = cmd.spawn().expect("the node binary starts");
    let log = Arc::new(Mutex::new(String::new()));
    let stdout = child.stdout.take().unwrap();
    let sink = log.clone();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let mut log = sink.lock().unwrap();
            log.push_str(&line);
            log.push('\n');
        }
    });
    Node {
        child,
        api_port: me.api_port,
        log,
    }
}

fn peer_tls_env(paths: &(PathBuf, PathBuf, PathBuf)) -> Vec<(&'static str, &Path)> {
    vec![
        ("QUORUM_PEER_TLS_CA_FILE", paths.0.as_path()),
        ("QUORUM_PEER_TLS_CERT_FILE", paths.1.as_path()),
        ("QUORUM_PEER_TLS_KEY_FILE", paths.2.as_path()),
    ]
}

/// One plain HTTP/1.1 request; returns the status and the body, or None if the node does not
/// answer.
fn http(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(head.as_bytes()).ok()?;
    let mut raw = String::new();
    let _ = stream.read_to_string(&mut raw);
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

fn health(port: u16) -> Option<serde_json::Value> {
    let (status, body) = http(port, "GET", "/health", "")?;
    if status != 200 {
        return None;
    }
    serde_json::from_str(&body).ok()
}

/// Polls until `check` passes or `limit` runs out.
fn eventually(limit: Duration, mut check: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

/// The API port of the node that the nodes on `ports` agree is the leader.
fn leader_among(ports: &[u16]) -> Option<u16> {
    let leaders: Vec<u16> = ports
        .iter()
        .copied()
        .filter(|&p| health(p).is_some_and(|h| h["role"] == "Leader"))
        .collect();
    (leaders.len() == 1).then(|| leaders[0])
}

fn specs(n: u32) -> Vec<Spec> {
    (1..=n)
        .map(|id| Spec {
            id,
            raft_port: free_port(),
            api_port: free_port(),
        })
        .collect()
}

#[test]
fn a_cluster_that_talks_only_over_mutual_tls_elects_a_leader_and_replicates() {
    let dir = scratch_dir("cluster");
    let ca = pki::PeerCa::new("quorum test cluster");
    let all = specs(3);
    let nodes: Vec<Node> = all
        .iter()
        .map(|s| {
            let certs = ca.write_node(&dir.join(format!("certs{}", s.id)), Some(s.id));
            start(s, &all, &dir, &peer_tls_env(&certs))
        })
        .collect();
    let ports: Vec<u16> = nodes.iter().map(|n| n.api_port).collect();

    let mut leader = None;
    assert!(
        eventually(Duration::from_secs(30), || {
            leader = leader_among(&ports);
            leader.is_some()
        }),
        "no single leader over mutual TLS"
    );
    let leader = leader.unwrap();
    for node in &nodes {
        assert!(node.log_contains("mutual TLS is on for the Raft peer port"));
    }

    let (status, body) = http(leader, "PUT", "/kv/over-tls", r#"{"value":"sealed"}"#).unwrap();
    assert_eq!(status, 200, "{body}");
    assert!(body.contains(r#""applied":true"#), "{body}");

    // Every node, followers included, gets the entry: replication really crossed the TLS links.
    let target = health(leader).unwrap()["commit_index"].as_u64().unwrap();
    for &port in &ports {
        assert!(
            eventually(Duration::from_secs(15), || health(port)
                .is_some_and(|h| h["last_applied"].as_u64() >= Some(target))),
            "node on {port} never applied the write"
        );
    }
    let (_, body) = http(leader, "GET", "/kv/over-tls", "").unwrap();
    assert!(body.contains(r#""value":"sealed""#), "{body}");

    drop(nodes);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_node_with_a_certificate_from_another_ca_gets_nothing_from_the_cluster() {
    let dir = scratch_dir("intruder");
    let ca = pki::PeerCa::new("quorum test cluster");
    let rogue_ca = pki::PeerCa::new("somebody else");
    let all = specs(3);

    let good: Vec<Node> = all[..2]
        .iter()
        .map(|s| {
            let certs = ca.write_node(&dir.join(format!("certs{}", s.id)), Some(s.id));
            start(s, &all, &dir, &peer_tls_env(&certs))
        })
        .collect();
    // The intruder trusts the real cluster CA, but its own certificate is from another CA.
    let rogue_certs = rogue_ca.write_node(&dir.join("certs3"), Some(3));
    std::fs::write(&rogue_certs.0, &ca.ca_pem).unwrap();
    let rogue = start(&all[2], &all, &dir, &peer_tls_env(&rogue_certs));

    // Two of three is a majority: the real nodes carry on without the intruder.
    let ports: Vec<u16> = good.iter().map(|n| n.api_port).collect();
    let mut leader = None;
    assert!(
        eventually(Duration::from_secs(30), || {
            leader = leader_among(&ports);
            leader.is_some()
        }),
        "the two real nodes never elected a leader"
    );
    let (status, body) = http(leader.unwrap(), "PUT", "/kv/secret", r#"{"value":"x"}"#).unwrap();
    assert_eq!(status, 200, "{body}");
    assert!(body.contains(r#""applied":true"#), "{body}");

    // Give replication every chance to reach the intruder; it must get nothing.
    std::thread::sleep(Duration::from_secs(3));
    let h = health(rogue.api_port).expect("the intruder's own API still answers");
    assert_eq!(h["last_applied"], 0, "{h}");
    assert_eq!(h["commit_index"], 0, "{h}");
    assert_ne!(h["role"], "Leader", "{h}");
    assert!(
        eventually(Duration::from_secs(10), || good
            .iter()
            .any(|n| n.log_contains("refused a peer connection"))),
        "the real nodes should log that they refused the intruder"
    );

    drop(good);
    drop(rogue);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Starts a node with the given peer TLS environment and waits for it to exit. Returns what it
/// printed on stderr, or panics if it kept running.
fn refused_with(envs: &[(&str, &Path)], tag: &str) -> String {
    let dir = scratch_dir(tag);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_node"));
    cmd.env("QUORUM_NODE_ID", "1")
        .env("QUORUM_LISTEN_ADDR", "127.0.0.1:0")
        .env("QUORUM_METRICS_ADDR", "127.0.0.1:0")
        .env("QUORUM_STORAGE_DIR", dir.join("data"))
        .env_remove("QUORUM_PEERS")
        .env_remove("QUORUM_PEER_TLS_CA_FILE")
        .env_remove("QUORUM_PEER_TLS_CERT_FILE")
        .env_remove("QUORUM_PEER_TLS_KEY_FILE")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (name, value) in envs {
        cmd.env(name, value);
    }
    let mut child = cmd.spawn().unwrap();
    let (tx, rx) = mpsc::channel();
    let mut stderr = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.read_to_string(&mut text);
        let _ = tx.send(text);
    });
    let exited = eventually(Duration::from_secs(15), || {
        child.try_wait().ok().flatten().is_some()
    });
    if !exited {
        let _ = child.kill();
        let _ = child.wait();
        panic!("{tag}: the node kept running with unusable peer TLS settings");
    }
    assert!(!child.wait().unwrap().success(), "{tag}: exit status");
    let message = rx.recv_timeout(Duration::from_secs(5)).unwrap_or_default();
    let _ = std::fs::remove_dir_all(&dir);
    message
}

#[test]
fn peer_tls_settings_that_cannot_be_used_stop_the_node() {
    let dir = scratch_dir("bad-settings");
    let ca = pki::PeerCa::new("quorum test cluster");
    let (ca_file, cert, key) = ca.write_node(&dir, Some(1));
    let missing = dir.join("missing.pem");
    let empty = Path::new("");

    let only_two = refused_with(
        &[
            ("QUORUM_PEER_TLS_CA_FILE", ca_file.as_path()),
            ("QUORUM_PEER_TLS_CERT_FILE", cert.as_path()),
        ],
        "only-two",
    );
    assert!(
        only_two.contains("QUORUM_PEER_TLS_KEY_FILE not set"),
        "{only_two}"
    );

    let gone = refused_with(
        &[
            ("QUORUM_PEER_TLS_CA_FILE", missing.as_path()),
            ("QUORUM_PEER_TLS_CERT_FILE", cert.as_path()),
            ("QUORUM_PEER_TLS_KEY_FILE", key.as_path()),
        ],
        "missing-ca",
    );
    assert!(gone.contains("missing.pem"), "{gone}");

    let blank = refused_with(
        &[
            ("QUORUM_PEER_TLS_CA_FILE", ca_file.as_path()),
            ("QUORUM_PEER_TLS_CERT_FILE", cert.as_path()),
            ("QUORUM_PEER_TLS_KEY_FILE", empty),
        ],
        "empty-key",
    );
    assert!(blank.contains("set but empty"), "{blank}");

    // A key that is not the certificate's.
    let (_, other_key) = ca.node(Some(1));
    let wrong_key = dir.join("other-key.pem");
    std::fs::write(&wrong_key, &other_key).unwrap();
    let mismatch = refused_with(
        &[
            ("QUORUM_PEER_TLS_CA_FILE", ca_file.as_path()),
            ("QUORUM_PEER_TLS_CERT_FILE", cert.as_path()),
            ("QUORUM_PEER_TLS_KEY_FILE", wrong_key.as_path()),
        ],
        "wrong-key",
    );
    assert!(mismatch.contains("cannot be used together"), "{mismatch}");
    let body: String = other_key
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .collect();
    assert!(
        !mismatch.contains(&body[..20]),
        "the key must never be printed"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_node_given_another_nodes_certificate_or_one_without_a_node_id_does_not_start() {
    let dir = scratch_dir("wrong-node");
    let ca = pki::PeerCa::new("quorum test cluster");
    let envs = |paths: &(PathBuf, PathBuf, PathBuf)| {
        vec![
            ("QUORUM_PEER_TLS_CA_FILE", paths.0.clone()),
            ("QUORUM_PEER_TLS_CERT_FILE", paths.1.clone()),
            ("QUORUM_PEER_TLS_KEY_FILE", paths.2.clone()),
        ]
    };

    // refused_with starts node 1.
    let node2 = envs(&ca.write_node(&dir.join("node2"), Some(2)));
    let refs: Vec<(&str, &Path)> = node2.iter().map(|(n, p)| (*n, p.as_path())).collect();
    let message = refused_with(&refs, "node2-cert");
    assert!(
        message.contains("node 2's, but this is node 1"),
        "{message}"
    );

    let anonymous = envs(&ca.write_node(&dir.join("anonymous"), None));
    let refs: Vec<(&str, &Path)> = anonymous.iter().map(|(n, p)| (*n, p.as_path())).collect();
    let message = refused_with(&refs, "no-id-cert");
    assert!(message.contains("names no node id"), "{message}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn without_peer_tls_the_node_warns_that_the_peer_port_is_in_the_clear() {
    let dir = scratch_dir("warn");
    let all = specs(1);
    let node = start(&all[0], &all, &dir, &[]);
    assert!(
        eventually(Duration::from_secs(20), || node
            .log_contains("the Raft peer port is plain TCP")),
        "no warning about the unprotected peer port"
    );
    drop(node);
    let _ = std::fs::remove_dir_all(&dir);
}
