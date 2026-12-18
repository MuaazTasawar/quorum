//! Certificates replaced while the node runs, through the real `node` binary: the HTTP API
//! serves a new certificate from the next connection on, a three-node cluster moves to a new
//! cluster CA without a restart and keeps replicating, and files that cannot be used are refused
//! while the certificate in use stays.

mod pki;

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn scratch_dir(name: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("quorum-reload-{name}-{}-{n}", std::process::id()));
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
    raft_port: u16,
    log: Arc<Mutex<String>>,
}

impl Node {
    fn count(&self, needle: &str) -> usize {
        self.log.lock().unwrap().matches(needle).count()
    }

    /// Waits until `needle` has been logged `times` times.
    fn wait_for(&self, needle: &str, times: usize) -> bool {
        eventually(Duration::from_secs(30), || self.count(needle) >= times)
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

fn specs(n: u32) -> Vec<Spec> {
    (1..=n)
        .map(|id| Spec {
            id,
            raft_port: free_port(),
            api_port: free_port(),
        })
        .collect()
}

/// Starts node `me` of `all`, checking its certificate files every second.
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
        .env("QUORUM_TLS_RELOAD_SECS", "1")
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
        raft_port: me.raft_port,
        log,
    }
}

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

/// Replaces `path`'s contents the way an operator's tooling should: write aside, then rename.
fn replace(path: &Path, text: &str) {
    let aside = path.with_extension("new");
    std::fs::write(&aside, text).unwrap();
    std::fs::rename(&aside, path).unwrap();
}

/// One plain HTTP/1.1 request; the status and the body, or None if the node does not answer.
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
    (status == 200).then(|| serde_json::from_str(&body).ok())?
}

/// An HTTPS GET of `/health`, trusting only `ca_pem`: the response, or the handshake's error.
fn https_health(port: u16, ca_pem: &str) -> Result<String, String> {
    https_get(port, ca_pem, "/health")
}

/// 2040-01-01 and 2050-01-01, in Unix time.
const YEAR_2040: f64 = 2_208_988_800.0;
const YEAR_2050: f64 = 2_524_608_000.0;

/// When the certificate of `endpoint` expires and whether newer files were refused, as a
/// `/metrics` text says.
fn certificate_metrics(metrics: &str, endpoint: &str) -> (Option<f64>, Option<f64>) {
    let value = |name: &str| {
        let series = format!("{name}{{endpoint=\"{endpoint}\"}} ");
        metrics
            .lines()
            .find_map(|line| line.strip_prefix(series.as_str())?.trim().parse().ok())
    };
    (
        value("quorum_tls_certificate_expiry_timestamp_seconds"),
        value("quorum_tls_files_refused"),
    )
}

fn https_get(port: u16, ca_pem: &str, path: &str) -> Result<String, String> {
    let config = pki::Pki::client_config(ca_pem);
    let name = rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
    let conn = rustls::ClientConnection::new(config, name).unwrap();
    let tcp = std::net::TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, tcp);
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tls.write_all(request.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    let read = tls.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).to_string();
    match read {
        Err(e) if text.is_empty() => Err(e.to_string()),
        _ => Ok(text),
    }
}

#[test]
fn the_http_api_serves_a_replaced_certificate_and_keeps_it_through_a_bad_one() {
    let dir = scratch_dir("api");
    let old = pki::generate_until("old API CA", 2040);
    let new = pki::generate_until("new API CA", 2050);
    let (cert, key, _) = old.write(&dir.join("tls"));
    let me = &specs(1)[0];
    let node = start(
        me,
        std::slice::from_ref(me),
        &dir,
        &[
            ("QUORUM_TLS_CERT_FILE", &cert),
            ("QUORUM_TLS_KEY_FILE", &key),
        ],
    );
    assert!(node.wait_for("metrics API listening", 1));
    assert!(node.count("TLS files are read again when they change") == 1);
    let port = node.api_port;
    let ok = |ca: &str| https_health(port, ca).is_ok_and(|r| r.starts_with("HTTP/1.1 200"));
    assert!(eventually(Duration::from_secs(10), || ok(&old.ca_pem)));
    assert!(!ok(&new.ca_pem));
    let metrics = |ca: &str| {
        let text = https_get(port, ca, "/metrics").unwrap();
        // This node is alone and has no peer certificate.
        assert_eq!(certificate_metrics(&text, "peer"), (None, None));
        certificate_metrics(&text, "api")
    };
    assert_eq!(metrics(&old.ca_pem), (Some(YEAR_2040), Some(0.0)));

    // The key first, then the certificate: in between, the pair does not match and is refused.
    replace(&key, &new.key_pem);
    assert!(
        node.wait_for("the changed TLS files cannot be used", 1),
        "a key without its certificate is refused"
    );
    assert!(ok(&old.ca_pem), "and the old certificate is still served");
    assert_eq!(metrics(&old.ca_pem), (Some(YEAR_2040), Some(1.0)));
    replace(&cert, &new.cert_pem);
    assert!(node.wait_for("new TLS certificate in use", 1));
    assert!(ok(&new.ca_pem), "the new certificate is served");
    assert!(!ok(&old.ca_pem), "and the old one no longer");
    assert_eq!(metrics(&new.ca_pem), (Some(YEAR_2050), Some(0.0)));

    // A file that is not a certificate at all changes nothing.
    replace(&cert, "not a certificate\n");
    assert!(node.wait_for("the changed TLS files cannot be used", 2));
    assert!(ok(&new.ca_pem));
    assert_eq!(node.count("new TLS certificate in use"), 1);
    assert_eq!(metrics(&new.ca_pem), (Some(YEAR_2050), Some(1.0)));

    drop(node);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Dials node `id` on `port` with a certificate for node 9 from `issuer`, trusting `trusted`,
/// and says whether the node accepted it. A node refuses a client certificate after the dialer
/// has finished its side of the handshake (TLS 1.3), so the answer is in what comes next: an
/// accepted connection stays open and quiet, a refused one is closed at once.
async fn dial(port: u16, id: u32, issuer: &pki::PeerCa, trusted: &str) -> bool {
    open(port, id, issuer, trusted).await.is_some()
}

/// [`dial`], keeping the connection if it was accepted.
async fn open(
    port: u16,
    id: u32,
    issuer: &pki::PeerCa,
    trusted: &str,
) -> Option<transport::Connection> {
    let (cert, key) = issuer.node(Some(9));
    let tls = transport::PeerTls::from_pem(trusted.as_bytes(), cert.as_bytes(), key.as_bytes())
        .unwrap()
        .with_handshake_timeout(Duration::from_secs(5));
    let Ok(mut conn) =
        transport::Connection::connect_tls(&format!("127.0.0.1:{port}"), Some(id), &tls).await
    else {
        return None;
    };
    conn.send(&raft_core::RpcMessage::Hello(9)).await.ok()?;
    tokio::time::timeout(Duration::from_secs(2), conn.recv())
        .await
        .is_err()
        .then_some(conn)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_cluster_moves_to_a_new_ca_without_a_restart() {
    let dir = scratch_dir("ca");
    let old = pki::PeerCa::new("old cluster CA");
    let new = pki::PeerCa::new("new cluster CA");
    let all = specs(3);
    let files: Vec<(PathBuf, PathBuf, PathBuf)> = all
        .iter()
        .map(|s| old.write_node(&dir.join(format!("certs{}", s.id)), Some(s.id)))
        .collect();
    let nodes: Vec<Node> = all
        .iter()
        .zip(&files)
        .map(|(s, (ca, cert, key))| {
            start(
                s,
                &all,
                &dir,
                &[
                    ("QUORUM_PEER_TLS_CA_FILE", ca.as_path()),
                    ("QUORUM_PEER_TLS_CERT_FILE", cert.as_path()),
                    ("QUORUM_PEER_TLS_KEY_FILE", key.as_path()),
                ],
            )
        })
        .collect();
    let ports: Vec<u16> = nodes.iter().map(|n| n.api_port).collect();
    let leader = || {
        let leaders: Vec<u16> = ports
            .iter()
            .copied()
            .filter(|&p| health(p).is_some_and(|h| h["role"] == "Leader"))
            .collect();
        (leaders.len() == 1).then(|| leaders[0])
    };
    let write_everywhere = |key: &str| {
        let port = leader().expect("one leader");
        let (status, body) = http(port, "PUT", &format!("/kv/{key}"), r#"{"value":"v"}"#).unwrap();
        assert_eq!(status, 200, "{body}");
        let target = health(port).unwrap()["commit_index"].as_u64().unwrap();
        for &p in &ports {
            assert!(
                eventually(Duration::from_secs(15), || health(p)
                    .is_some_and(|h| h["last_applied"].as_u64() >= Some(target))),
                "node on {p} never applied {key}"
            );
        }
    };
    assert!(eventually(Duration::from_secs(30), || leader().is_some()));
    write_everywhere("before");
    let raft = nodes[0].raft_port;
    assert!(dial(raft, 1, &old, &old.ca_pem).await);
    assert!(!dial(raft, 1, &new, &new.ca_pem).await);

    let metrics = || {
        let (_, text) = http(ports[0], "GET", "/metrics", "").unwrap();
        // The HTTP API is plain HTTP here.
        assert_eq!(certificate_metrics(&text, "api"), (None, None));
        certificate_metrics(&text, "peer")
    };
    let (at_first, refused) = metrics();
    assert!(at_first > Some(YEAR_2050), "{at_first:?}");
    assert_eq!(refused, Some(0.0));

    // Another node's certificate is refused: this node keeps its own.
    let (cert2, key2) = old.node_until(Some(2), 2040);
    replace(&files[0].2, &key2);
    replace(&files[0].1, &cert2);
    assert!(
        nodes[0].wait_for("node 2's", 1),
        "another node's certificate is refused"
    );
    assert!(
        dial(raft, 1, &old, &old.ca_pem).await,
        "the old one is still presented"
    );
    assert_eq!(metrics(), (at_first, Some(1.0)));

    // Step 1: every node trusts both CAs and presents a certificate from the new one.
    let both = format!("{}{}", old.ca_pem, new.ca_pem);
    for (s, (ca, cert, key)) in all.iter().zip(&files) {
        let (c, k) = new.node_until(Some(s.id), 2050);
        replace(ca, &both);
        replace(key, &k);
        replace(cert, &c);
    }
    for node in &nodes {
        assert!(node.wait_for("new TLS certificate in use", 1));
    }
    write_everywhere("during");
    assert_eq!(metrics(), (Some(YEAR_2050), Some(0.0)));
    assert!(dial(raft, 1, &new, &new.ca_pem).await);
    assert!(
        dial(raft, 1, &old, &both).await,
        "old certificates still trusted"
    );
    let mut made_before = open(raft, 1, &old, &both).await.expect("accepted");

    // Step 2: the old CA is trusted no more.
    for (ca, _, _) in &files {
        replace(ca, &new.ca_pem);
    }
    for node in &nodes {
        assert!(node.wait_for("new TLS certificate in use", 2));
    }
    // The connection made with an old-CA certificate does not outlive the old CA.
    let closed = tokio::time::timeout(Duration::from_secs(10), made_before.recv()).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "an old connection stayed open"
    );
    assert!(nodes[0].wait_for("closing a connection made before", 1));
    write_everywhere("after");
    assert!(dial(raft, 1, &new, &new.ca_pem).await);
    assert!(
        !dial(raft, 1, &old, &both).await,
        "a certificate from the old CA is refused now"
    );

    drop(nodes);
    let _ = std::fs::remove_dir_all(&dir);
}
