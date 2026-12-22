//! The real `node` binary asked to stop: it ends at once and cleanly, whatever connections are
//! open, and has lost nothing when it is started again. Signals are sent with the shell's
//! `kill`, so these run on Unix only.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn scratch_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("quorum-stop-{name}-{}", std::process::id()));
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

struct Node {
    child: Child,
    port: u16,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    /// A cluster of one, or with `peers` a member of a larger one.
    fn start(dir: &Path, peers: &str) -> Self {
        Self::start_member(1, free_port(), dir, peers, "300")
    }

    fn start_member(
        id: u64,
        listen_port: u16,
        dir: &Path,
        peers: &str,
        election_timeout_ms: &str,
    ) -> Self {
        let port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_node"))
            .env("QUORUM_NODE_ID", id.to_string())
            .env("QUORUM_LISTEN_ADDR", format!("127.0.0.1:{listen_port}"))
            .env("QUORUM_METRICS_ADDR", format!("127.0.0.1:{port}"))
            .env("QUORUM_PEERS", peers)
            .env("QUORUM_STORAGE_DIR", dir)
            .env("QUORUM_ELECTION_TIMEOUT_MS", election_timeout_ms)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("the node binary starts");
        let node = Self { child, port };
        assert!(
            eventually(|| node.http("GET", "/health", "").is_some()),
            "the node never answered"
        );
        node
    }

    fn http(&self, method: &str, path: &str, body: &str) -> Option<String> {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).ok()?;
        (!answer.is_empty()).then_some(answer)
    }

    /// Sends `signal`; gives the exit code and how long the node took to end.
    fn stop(&mut self, signal: &str) -> (Option<i32>, Duration) {
        let asked = Instant::now();
        // The shell's own `kill`: minimal images have no program of that name.
        let sent = Command::new("sh")
            .args(["-c", &format!("kill -{signal} {}", self.child.id())])
            .status()
            .unwrap();
        assert!(sent.success());
        let mut status = None;
        eventually(|| {
            status = self.child.try_wait().unwrap();
            status.is_some()
        });
        (status.and_then(|s| s.code()), asked.elapsed())
    }
}

fn eventually(mut check: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    false
}

#[test]
fn a_node_asked_to_stop_ends_at_once_and_keeps_its_data() {
    let dir = scratch_dir("data");
    for (round, signal) in ["TERM", "INT"].into_iter().enumerate() {
        let mut node = Node::start(&dir, "");
        let put = |key: &str| {
            let answer = node.http("PUT", &format!("/kv/{key}"), r#"{"value":"v"}"#);
            answer.is_some_and(|a| a.contains("\"applied\":true"))
        };
        assert!(eventually(|| put(&format!("k{round}"))));
        if round > 0 {
            let before = node.http("GET", "/kv/k0", "").unwrap();
            assert!(before.contains("\"found\":true"), "{before}");
        }

        // Connections that would stay open for ever must not hold the node up.
        let idle = TcpStream::connect(("127.0.0.1", node.port)).unwrap();
        let mut stream = TcpStream::connect(("127.0.0.1", node.port)).unwrap();
        stream
            .write_all(
                b"GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
                  Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
            )
            .unwrap();
        let mut first = [0; 12];
        stream.read_exact(&mut first).unwrap();
        assert_eq!(&first, b"HTTP/1.1 101");

        let (code, took) = node.stop(signal);
        assert_eq!(code, Some(0), "SIG{signal}");
        assert!(
            took < Duration::from_secs(4),
            "SIG{signal} took {took:?}, close to being killed"
        );
        drop((idle, stream));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_node_without_a_majority_stops_too() {
    let dir = scratch_dir("alone");
    let peers = format!("2=127.0.0.1:{},3=127.0.0.1:{}", free_port(), free_port());
    let mut node = Node::start(&dir, &peers);
    let (code, took) = node.stop("TERM");
    assert_eq!(code, Some(0));
    assert!(took < Duration::from_secs(4), "took {took:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

fn is_leader(node: &Node) -> bool {
    node.http("GET", "/health", "")
        .is_some_and(|a| a.contains("\"role\":\"Leader\""))
}

#[test]
fn a_leader_asked_to_stop_hands_over_before_an_election_timeout_could_pass() {
    let dir = scratch_dir("handover");
    let listen: Vec<u16> = (0..3).map(|_| free_port()).collect();
    // A one-second election timeout: without a handover no follower even asks for votes
    // until a second after the leader went quiet.
    let mut nodes: Vec<Node> = (1..=3u64)
        .map(|id| {
            let peers: Vec<String> = (1..=3u64)
                .filter(|&p| p != id)
                .map(|p| format!("{p}=127.0.0.1:{}", listen[p as usize - 1]))
                .collect();
            let own = dir.join(format!("node{id}"));
            Node::start_member(id, listen[id as usize - 1], &own, &peers.join(","), "1000")
        })
        .collect();
    let mut leader = None;
    assert!(eventually(|| {
        leader = nodes.iter().position(is_leader);
        leader.is_some()
    }));
    let leader = leader.unwrap();
    let put = nodes[leader]
        .http("PUT", "/kv/before", r#"{"value":"v"}"#)
        .unwrap();
    assert!(put.contains("\"applied\":true"), "{put}");

    let asked = Instant::now();
    let (code, took) = nodes[leader].stop("TERM");
    let mut stopped = nodes.remove(leader);
    let mut new_leader = None;
    assert!(eventually(|| {
        new_leader = nodes.iter().position(is_leader);
        new_leader.is_some()
    }));
    let changed_after = asked.elapsed();

    assert_eq!(code, Some(0));
    assert!(took < Duration::from_secs(4), "took {took:?}");
    assert!(
        changed_after < Duration::from_millis(1000),
        "a new leader only after {changed_after:?}"
    );
    let read = nodes[new_leader.unwrap()]
        .http("GET", "/kv/before", "")
        .unwrap();
    assert!(read.contains("\"found\":true"), "{read}");
    let _ = stopped.child.wait();
    drop(nodes);
    let _ = std::fs::remove_dir_all(&dir);
}
