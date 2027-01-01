//! The settings that tune consensus timing and protect the API, checked through the real `node`
//! binary: unit tests cover parsing and the cluster, but only a started process shows that an
//! environment variable is actually read and reaches the node.

mod pki;
mod ports;

use ports::free_port;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const READ_TOKEN: &str = "read-token-0123456789abcdef";
const ADMIN_TOKEN: &str = "admin-token-0123456789abcdef";

fn scratch_dir(name: &str) -> PathBuf {
    // Unique per call: tests in one binary run in parallel and must never share a folder.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("quorum-startup-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Starts a single-node server on ephemeral ports with the given extra environment. The
/// settings under test are removed first, so the test machine's own cannot leak in.
fn spawn_node_with(dir: &Path, envs: &[(&str, &str)]) -> Child {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_node"));
    cmd.env("QUORUM_NODE_ID", "1")
        .env("QUORUM_LISTEN_ADDR", "127.0.0.1:0")
        .env("QUORUM_METRICS_ADDR", "127.0.0.1:0")
        .env("QUORUM_STORAGE_DIR", dir)
        .env_remove("QUORUM_PEERS")
        .env_remove("QUORUM_ELECTION_TIMEOUT_MS")
        .env_remove("QUORUM_HEARTBEAT_MS")
        .env_remove("QUORUM_TOKENS_FILE")
        .env_remove("QUORUM_AUTH_PROTECT_OBSERVABILITY")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in envs {
        cmd.env(name, value);
    }
    cmd.spawn().expect("the node binary starts")
}

fn spawn_node(dir: &Path, election_timeout: Option<&str>) -> Child {
    match election_timeout {
        Some(value) => spawn_node_with(dir, &[("QUORUM_ELECTION_TIMEOUT_MS", value)]),
        None => spawn_node_with(dir, &[]),
    }
}

/// Reads the node's log until a line contains `needle`. Returns that line and everything
/// logged up to and including it, or None if the process ends or 20 s pass first.
fn log_until(child: &mut Child, needle: &str) -> Option<(String, String)> {
    let stdout = child.stdout.take().unwrap();
    let needle = needle.to_string();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut seen = String::new();
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            seen.push_str(&line);
            seen.push('\n');
            if line.contains(&needle) {
                let _ = tx.send((line, seen));
                return;
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(20)).ok()
}

fn election_timing_line(child: &mut Child) -> Option<String> {
    log_until(child, "election timing").map(|(line, _)| line)
}

fn stop(mut child: Child, dir: &Path) {
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(dir);
}

/// Waits for a node that should refuse to start to exit, and returns how and what it said on
/// stderr. A node that kept running is a failure, not a hang: it is killed and reported.
fn exit_with_message(mut child: Child, what: &str) -> (ExitStatus, String) {
    for _ in 0..200 {
        if let Some(status) = child.try_wait().expect("the node can be polled") {
            let mut message = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut message)
                .unwrap();
            return (status, message);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("{what} was accepted: the node kept running");
}

#[test]
fn a_port_that_is_taken_stops_the_node_and_is_named() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    for setting in ["QUORUM_METRICS_ADDR", "QUORUM_LISTEN_ADDR"] {
        let dir = scratch_dir("port");
        let child = spawn_node_with(&dir, &[(setting, &address)]);
        let (status, message) = exit_with_message(child, "a port in use");
        assert!(!status.success());
        assert!(
            message.contains(setting) && message.contains(&address),
            "{message}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---- election timeout ------------------------------------------------------------

#[test]
fn the_election_timeout_variable_reaches_the_running_node() {
    let dir = scratch_dir("set");
    let mut child = spawn_node(&dir, Some("400"));
    let line = election_timing_line(&mut child);
    stop(child, &dir);

    let line = line.expect("the node logs its election timing");
    assert!(line.contains("\"election_timeout_min_ms\":400"), "{line}");
    assert!(line.contains("\"election_timeout_max_ms\":800"), "{line}");
    assert!(line.contains("\"heartbeat_ms\":100"), "{line}");
}

#[test]
fn without_the_variable_the_node_uses_the_one_second_default() {
    let dir = scratch_dir("default");
    let mut child = spawn_node(&dir, None);
    let line = election_timing_line(&mut child);
    stop(child, &dir);

    let line = line.expect("the node logs its election timing");
    assert!(line.contains("\"election_timeout_min_ms\":1000"), "{line}");
    assert!(line.contains("\"election_timeout_max_ms\":2000"), "{line}");
    assert!(line.contains("\"heartbeat_ms\":250"), "{line}");
}

#[test]
fn a_nonsense_election_timeout_stops_the_node_from_starting() {
    for bad in ["10", "abc", "70000"] {
        let dir = scratch_dir(&format!("bad{bad}"));
        let child = spawn_node(&dir, Some(bad));
        let (status, message) = exit_with_message(child, &format!("{bad:?}"));
        let _ = std::fs::remove_dir_all(&dir);

        assert!(!status.success(), "{bad:?} must not start a node");
        assert!(
            message.contains("QUORUM_ELECTION_TIMEOUT_MS"),
            "{bad:?}: the error should name the variable, got {message:?}"
        );
    }
}

#[test]
fn the_heartbeat_variable_reaches_the_running_node() {
    let dir = scratch_dir("heartbeat");
    let mut child = spawn_node_with(
        &dir,
        &[
            ("QUORUM_ELECTION_TIMEOUT_MS", "1000"),
            ("QUORUM_HEARTBEAT_MS", "100"),
        ],
    );
    let line = election_timing_line(&mut child);
    stop(child, &dir);

    let line = line.expect("the node logs its election timing");
    assert!(line.contains("\"election_timeout_min_ms\":1000"), "{line}");
    assert!(line.contains("\"heartbeat_ms\":100"), "{line}");
}

#[test]
fn a_heartbeat_too_slow_for_the_election_timeout_stops_the_node() {
    let dir = scratch_dir("slowbeat");
    let child = spawn_node_with(
        &dir,
        &[
            ("QUORUM_ELECTION_TIMEOUT_MS", "1000"),
            ("QUORUM_HEARTBEAT_MS", "800"),
        ],
    );
    let (status, message) = exit_with_message(child, "a heartbeat of 800 ms");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!status.success());
    assert!(message.contains("QUORUM_HEARTBEAT_MS"), "{message:?}");
}

// ---- storage directory -------------------------------------------------------------

#[test]
fn a_second_node_on_the_same_storage_directory_refuses_to_start() {
    /// Stops the first node even when an assertion fails, so a failing run leaves no node behind.
    struct StopOnDrop(Option<Child>, PathBuf);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            if let Some(child) = self.0.take() {
                stop(child, &self.1);
            }
        }
    }

    let dir = scratch_dir("shared");
    let mut first = StopOnDrop(Some(spawn_node(&dir, None)), dir.clone());
    // Wait until the first holds the directory: it logs its timing after opening storage.
    assert!(election_timing_line(first.0.as_mut().unwrap()).is_some());

    let second = spawn_node(&dir, None);
    let (status, message) = exit_with_message(second, "a second node on the same directory");
    drop(first);
    assert!(!status.success());
    assert!(
        message.contains("in use by another running node"),
        "{message:?}"
    );
}

#[test]
fn a_node_whose_log_has_a_damaged_record_refuses_to_start_and_says_where() {
    let dir = scratch_dir("damaged-wal");
    std::fs::create_dir_all(&dir).unwrap();
    // A WAL in the current format whose only record does not match its checksum.
    let mut wal = b"QWAL".to_vec();
    wal.extend_from_slice(&2u32.to_le_bytes());
    // [length 3][a checksum that is not the length's][entry checksum][entry]
    wal.extend_from_slice(&3u32.to_le_bytes());
    wal.extend_from_slice(&0x1234_5678u32.to_le_bytes());
    wal.extend_from_slice(&0u32.to_le_bytes());
    wal.extend_from_slice(&[1, 2, 3]);
    std::fs::write(dir.join("wal.log"), &wal).unwrap();

    let child = spawn_node(&dir, None);
    let (status, message) = exit_with_message(child, "a node with a damaged WAL");
    let after = std::fs::read(dir.join("wal.log")).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!status.success());
    assert!(
        message.contains("record at byte 8 fails its checksum"),
        "{message:?}"
    );
    assert_eq!(after, wal, "the damaged log is left for inspection");
}

// ---- API authentication ----------------------------------------------------------

fn write_tokens(tag: &str, text: &str) -> PathBuf {
    let dir = scratch_dir(&format!("tokens-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("tokens.txt");
    std::fs::write(&path, text).unwrap();
    path
}

#[test]
fn a_token_file_that_cannot_be_used_stops_the_node_instead_of_turning_authentication_off() {
    let missing = std::env::temp_dir().join("quorum-no-such-token-file.txt");
    let empty = write_tokens("empty", "# nothing here\n");
    let weak = write_tokens("weak", "admin short\n");
    let cases: Vec<(PathBuf, &str)> = vec![
        (missing, "token file"),
        (empty.clone(), "no tokens"),
        (weak.clone(), "at least"),
    ];
    for (path, expected) in cases {
        let dir = scratch_dir("badtokens");
        let child = spawn_node_with(&dir, &[("QUORUM_TOKENS_FILE", path.to_str().unwrap())]);
        let (status, message) = exit_with_message(child, &format!("{path:?}"));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!status.success(), "{path:?}");
        assert!(message.contains(expected), "{path:?}: {message:?}");
    }
    let _ = std::fs::remove_dir_all(empty.parent().unwrap());
    let _ = std::fs::remove_dir_all(weak.parent().unwrap());
}

#[test]
fn protecting_observability_without_tokens_stops_the_node() {
    let dir = scratch_dir("protect-only");
    let child = spawn_node_with(&dir, &[("QUORUM_AUTH_PROTECT_OBSERVABILITY", "true")]);
    let (status, message) = exit_with_message(child, "protection without tokens");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!status.success());
    assert!(
        message.contains("QUORUM_AUTH_PROTECT_OBSERVABILITY"),
        "{message:?}"
    );
}

#[test]
fn a_token_file_turns_authentication_on_and_no_token_is_ever_logged() {
    let path = write_tokens("on", &format!("read {READ_TOKEN}\nadmin {ADMIN_TOKEN}\n"));
    let dir = scratch_dir("auth-on");
    let mut child = spawn_node_with(&dir, &[("QUORUM_TOKENS_FILE", path.to_str().unwrap())]);
    let logged = log_until(&mut child, "API authentication is on");
    stop(child, &dir);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());

    let (line, everything) = logged.expect("the node says authentication is on");
    assert!(line.contains("\"read_tokens\":1"), "{line}");
    assert!(line.contains("\"admin_tokens\":1"), "{line}");
    assert!(line.contains("\"write_tokens\":0"), "{line}");
    assert!(line.contains("\"protect_observability\":false"), "{line}");
    for secret in [READ_TOKEN, ADMIN_TOKEN] {
        assert!(
            !everything.contains(secret),
            "a token was logged:\n{everything}"
        );
    }
}

#[test]
fn without_a_token_file_the_node_warns_that_authentication_is_off() {
    let dir = scratch_dir("auth-off");
    let mut child = spawn_node_with(&dir, &[]);
    let logged = log_until(&mut child, "API authentication is OFF");
    stop(child, &dir);
    let (line, _) = logged.expect("the node warns that authentication is off");
    assert!(line.contains("\"level\":\"WARN\""), "{line}");
}

// ---- the running node enforces its token file -----------------------------------

/// One plain HTTP/1.1 request to `127.0.0.1:port`; returns the status code.
fn http_status(port: u16, method: &str, path: &str, token: Option<&str>, body: &[u8]) -> u16 {
    use std::io::Write;
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("the node listens");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let auth = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{auth}\
         Content-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut raw = String::new();
    let _ = stream.read_to_string(&mut raw);
    raw.split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("no HTTP status in {raw:?}"))
}

#[test]
fn the_running_node_enforces_the_token_file_it_was_given() {
    let tokens = write_tokens(
        "enforce",
        &format!("read {READ_TOKEN}\nadmin {ADMIN_TOKEN}\n"),
    );
    let dir = scratch_dir("enforce");
    let port = free_port();
    let metrics_addr = format!("127.0.0.1:{port}");
    let mut child = spawn_node_with(
        &dir,
        &[
            ("QUORUM_TOKENS_FILE", tokens.to_str().unwrap()),
            ("QUORUM_METRICS_ADDR", &metrics_addr),
        ],
    );
    let listening = log_until(&mut child, "metrics API listening");

    let results = listening.map(|_| {
        [
            http_status(port, "GET", "/kv/a", None, b""),
            http_status(
                port,
                "GET",
                "/kv/a",
                Some("wrong-token-0123456789abcdef"),
                b"",
            ),
            http_status(port, "GET", "/kv/a", Some(READ_TOKEN), b""),
            http_status(port, "PUT", "/kv/a", Some(READ_TOKEN), b"x"),
            http_status(port, "POST", "/admin/members", Some(READ_TOKEN), b"{}"),
            http_status(port, "GET", "/health", None, b""),
        ]
    });
    stop(child, &dir);
    let _ = std::fs::remove_dir_all(tokens.parent().unwrap());

    let [no_token, wrong, read_ok, read_put, read_admin, health] =
        results.expect("the node says it is listening");
    assert_eq!(no_token, 401, "a request without a token");
    assert_eq!(wrong, 401, "a request with a wrong token");
    assert_eq!(read_ok, 200, "a read with a read token");
    assert_eq!(read_put, 403, "a write with a read token");
    assert_eq!(read_admin, 403, "a membership change with a read token");
    assert_eq!(health, 200, "/health is open by default");
}

// ---- TLS for the HTTP API -------------------------------------------------------

fn tls_files(tag: &str, pki: &pki::Pki) -> (PathBuf, PathBuf, PathBuf) {
    let dir = scratch_dir(&format!("tls-{tag}"));
    pki.write(&dir)
}

fn remove_parent(path: &Path) {
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn tls_settings_that_cannot_be_used_stop_the_node_instead_of_serving_plain_http() {
    let good = pki::generate("Quorum test CA");
    let other = pki::generate("Another CA");
    let (cert, key, _) = tls_files("good", &good);
    let (_, other_key, _) = tls_files("other", &other);
    let garbage = cert.parent().unwrap().join("garbage.pem");
    std::fs::write(&garbage, "not a certificate\n").unwrap();
    let missing = std::env::temp_dir().join("quorum-no-such-cert.pem");

    let c = |p: &Path| p.to_str().unwrap().to_string();
    let cases: Vec<(Vec<(&str, String)>, &str)> = vec![
        // One of the pair.
        (
            vec![("QUORUM_TLS_CERT_FILE", c(&cert))],
            "QUORUM_TLS_KEY_FILE",
        ),
        (
            vec![("QUORUM_TLS_KEY_FILE", c(&key))],
            "QUORUM_TLS_CERT_FILE",
        ),
        // Set but empty.
        (
            vec![
                ("QUORUM_TLS_CERT_FILE", String::new()),
                ("QUORUM_TLS_KEY_FILE", c(&key)),
            ],
            "set but empty",
        ),
        // Files that cannot be used.
        (
            vec![
                ("QUORUM_TLS_CERT_FILE", c(&missing)),
                ("QUORUM_TLS_KEY_FILE", c(&key)),
            ],
            "certificate file",
        ),
        (
            vec![
                ("QUORUM_TLS_CERT_FILE", c(&garbage)),
                ("QUORUM_TLS_KEY_FILE", c(&key)),
            ],
            "holds no certificate",
        ),
        (
            vec![
                ("QUORUM_TLS_CERT_FILE", c(&cert)),
                ("QUORUM_TLS_KEY_FILE", c(&garbage)),
            ],
            "private key",
        ),
        // A key that is not this certificate's.
        (
            vec![
                ("QUORUM_TLS_CERT_FILE", c(&cert)),
                ("QUORUM_TLS_KEY_FILE", c(&other_key)),
            ],
            "cannot be used together",
        ),
    ];
    for (envs, expected) in cases {
        let dir = scratch_dir("badtls");
        let borrowed: Vec<(&str, &str)> = envs.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let child = spawn_node_with(&dir, &borrowed);
        let (status, message) = exit_with_message(child, &format!("{envs:?}"));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!status.success(), "{envs:?}");
        assert!(message.contains(expected), "{envs:?}: {message:?}");
    }
    remove_parent(&cert);
    remove_parent(&other_key);
}

/// An HTTPS GET to `127.0.0.1:port`, trusting only `ca_pem`, checking the certificate against
/// `localhost`. Returns the whole response.
fn https_get(port: u16, ca_pem: &str, path: &str) -> String {
    let config = pki::Pki::client_config(ca_pem);
    let name = rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
    let conn = rustls::ClientConnection::new(config, name).unwrap();
    let tcp = std::net::TcpStream::connect(("127.0.0.1", port)).expect("the node listens");
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, tcp);
    write!(
        tls,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut raw = Vec::new();
    // The server closes without a TLS close notification; what was read before that is the answer.
    let _ = tls.read_to_end(&mut raw);
    String::from_utf8_lossy(&raw).to_string()
}

#[test]
fn a_node_with_a_certificate_serves_https_and_not_plain_http() {
    let pki = pki::generate("Quorum test CA");
    let (cert, key, _) = tls_files("serve", &pki);
    let dir = scratch_dir("serve");
    let port = free_port();
    let metrics_addr = format!("127.0.0.1:{port}");
    let mut child = spawn_node_with(
        &dir,
        &[
            ("QUORUM_TLS_CERT_FILE", cert.to_str().unwrap()),
            ("QUORUM_TLS_KEY_FILE", key.to_str().unwrap()),
            ("QUORUM_METRICS_ADDR", &metrics_addr),
        ],
    );
    let listening = log_until(&mut child, "metrics API listening");

    let outcome = listening.map(|(_, logged)| {
        let secure = https_get(port, &pki.ca_pem, "/health");
        // A plain-HTTP client talking to the same port.
        let mut plain = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        plain
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let _ = plain.write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let mut raw = Vec::new();
        let _ = plain.read_to_end(&mut raw);
        (logged, secure, String::from_utf8_lossy(&raw).to_string())
    });
    stop(child, &dir);
    remove_parent(&cert);

    let (logged, secure, plain) = outcome.expect("the node says it is listening");
    assert!(logged.contains("HTTPS is on"), "{logged}");
    assert!(secure.starts_with("HTTP/1.1 200"), "{secure}");
    assert!(secure.contains("\"node_id\":1"), "{secure}");
    assert!(
        !plain.contains("HTTP/1.1") && !plain.contains("node_id"),
        "plain HTTP was answered: {plain:?}"
    );
}

#[test]
fn tokens_without_tls_warn_that_they_cross_the_network_in_clear_text() {
    let tokens = write_tokens("clear", &format!("read {READ_TOKEN}\n"));
    let dir = scratch_dir("clear");
    let mut child = spawn_node_with(&dir, &[("QUORUM_TOKENS_FILE", tokens.to_str().unwrap())]);
    let logged = log_until(&mut child, "clear text");
    stop(child, &dir);
    remove_parent(&tokens);
    let (line, _) = logged.expect("the node warns about plain HTTP with tokens");
    assert!(line.contains("\"level\":\"WARN\""), "{line}");
}
