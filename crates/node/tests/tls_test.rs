//! TLS for the HTTP API against real clusters over real sockets: what a trusting client gets, what
//! an untrusting or plain-HTTP client does not, and how the listener copes with clients that stall.

mod common;
mod pki;

use client::{ClientConfig, QuorumClient};
use common::TestCluster;
use node::auth::{Auth, Role};
use pki::Pki;
use rustls::pki_types::ServerName;
use serde_json::Value;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

const SETTLE: Duration = common::ELECTION_WAIT;
const HANDSHAKE: Duration = Duration::from_secs(10);
const WRITE_TOKEN: &str = "write-token-0123456789abcdef";

struct Reply {
    status: u16,
    headers: String,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| panic!("{e}: {}", self.text()))
    }
}

/// The name a client checks the certificate against.
fn by_address() -> ServerName<'static> {
    ServerName::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST).into())
}

fn by_name(name: &str) -> ServerName<'static> {
    ServerName::try_from(name.to_string()).unwrap()
}

async fn connect(
    addr: SocketAddr,
    connector: &TlsConnector,
    name: ServerName<'static>,
) -> std::io::Result<TlsStream<TcpStream>> {
    let tcp = TcpStream::connect(addr).await?;
    connector.connect(name, tcp).await
}

/// Reads until the server closes. A server that drops the connection without a TLS close
/// notification is how this one ends a `Connection: close` exchange, so that is an end, not an
/// error.
async fn read_all(stream: &mut TlsStream<TcpStream>) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => panic!("reading the response: {e}"),
        }
    }
    raw
}

fn parse(raw: Vec<u8>) -> Reply {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no complete response: {:?}", String::from_utf8_lossy(&raw)));
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let mut body = raw[split + 4..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        body = dechunk(&body);
    }
    Reply {
        status,
        headers: head,
        body,
    }
}

fn dechunk(mut data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let Some(line_end) = data.windows(2).position(|w| w == b"\r\n") else {
            return out;
        };
        let size =
            usize::from_str_radix(std::str::from_utf8(&data[..line_end]).unwrap().trim(), 16)
                .unwrap();
        data = &data[line_end + 2..];
        if size == 0 || data.len() < size {
            return out;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[(size + 2).min(data.len())..];
    }
}

async fn https(
    addr: SocketAddr,
    connector: &TlsConnector,
    name: ServerName<'static>,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> Reply {
    let mut stream = connect(addr, connector, name)
        .await
        .expect("the TLS handshake succeeds");
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    parse(read_all(&mut stream).await)
}

fn octets() -> (&'static str, String) {
    ("Content-Type", "application/octet-stream".into())
}

/// A started 3-node cluster whose leader serves HTTPS under `auth`.
async fn tls_leader(pki: &Pki, auth: Auth, handshake: Duration) -> (TestCluster, SocketAddr) {
    let cluster = TestCluster::start(&[1, 2, 3]);
    let leader = cluster.wait_for_leader(SETTLE).await;
    let addr = cluster
        .serve_https(
            leader,
            Duration::from_secs(3),
            auth,
            pki.server_config("leader"),
            handshake,
        )
        .await;
    (cluster, addr)
}

// ---- tests ---------------------------------------------------------------------

#[tokio::test]
async fn https_serves_the_whole_api_to_a_client_that_trusts_the_certificate() {
    let pki = pki::generate("Quorum test CA");
    let (_cluster, addr) = tls_leader(&pki, Auth::disabled(), HANDSHAKE).await;
    let connector = pki.connector();

    // The certificate is valid for the address and for the name, and a client may use either.
    for name in [by_address(), by_name("localhost")] {
        let put = https(
            addr,
            &connector,
            name.clone(),
            "PUT",
            "/kv/a",
            &[octets()],
            b"1",
        )
        .await;
        assert_eq!(put.status, 200, "{}", put.text());
        assert_eq!(put.json()["applied"], true);
        let get = https(addr, &connector, name.clone(), "GET", "/kv/a", &[], b"").await;
        assert_eq!(get.json()["found"], true);
        for path in ["/health", "/metrics", "/dashboard"] {
            let r = https(addr, &connector, name.clone(), "GET", path, &[], b"").await;
            assert_eq!(r.status, 200, "{path}");
        }
        let del = https(addr, &connector, name, "DELETE", "/kv/a", &[], b"").await;
        assert_eq!(del.status, 200);
    }
}

#[tokio::test]
async fn plain_http_to_a_tls_port_gets_no_answer() {
    let pki = pki::generate("Quorum test CA");
    let (_cluster, addr) = tls_leader(&pki, Auth::disabled(), HANDSHAKE).await;

    let mut tcp = TcpStream::connect(addr).await.unwrap();
    let _ = tcp
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await;
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut raw)).await;
    let text = String::from_utf8_lossy(&raw);
    assert!(
        !text.contains("HTTP/1.1") && !text.contains("is_leader"),
        "a plain request was answered over a TLS port: {text:?}"
    );
}

#[tokio::test]
async fn a_certificate_the_client_does_not_trust_or_that_is_for_another_name_is_refused() {
    let pki = pki::generate("Quorum test CA");
    let (_cluster, addr) = tls_leader(&pki, Auth::disabled(), HANDSHAKE).await;

    // A client that trusts some other authority.
    let other = pki::generate("Some other CA");
    let error = connect(addr, &other.connector(), by_address())
        .await
        .expect_err("an untrusted certificate must be refused");
    let text = error.to_string().to_lowercase();
    assert!(
        text.contains("unknownissuer") || text.contains("unknown"),
        "{error}"
    );
    // A client that trusts the right authority but expects another name.
    let error = connect(addr, &pki.connector(), by_name("evil.example"))
        .await
        .expect_err("a certificate for another name must be refused");
    let text = error.to_string().to_lowercase();
    assert!(
        text.contains("notvalidforname") || text.contains("not valid for"),
        "{error}"
    );
    // A client that trusts nobody.
    let nobody = TlsConnector::from(Pki::client_config(""));
    assert!(connect(addr, &nobody, by_address()).await.is_err());
}

#[tokio::test]
async fn tokens_and_tls_work_together() {
    let pki = pki::generate("Quorum test CA");
    let auth = Auth::from_entries(vec![(Role::Write, WRITE_TOKEN.into())]).unwrap();
    let (_cluster, addr) = tls_leader(&pki, auth, HANDSHAKE).await;
    let connector = pki.connector();

    let no_token = https(addr, &connector, by_address(), "GET", "/kv/a", &[], b"").await;
    assert_eq!(no_token.status, 401);
    assert!(
        no_token.headers.to_lowercase().contains("www-authenticate"),
        "{}",
        no_token.headers
    );
    let bearer = ("Authorization", format!("Bearer {WRITE_TOKEN}"));
    let put = https(
        addr,
        &connector,
        by_address(),
        "PUT",
        "/kv/a",
        &[bearer.clone(), octets()],
        b"x",
    )
    .await;
    assert_eq!(
        (put.status, put.json()["applied"].clone()),
        (200, true.into())
    );
    let get = https(
        addr,
        &connector,
        by_address(),
        "GET",
        "/kv/a",
        &[bearer],
        b"",
    )
    .await;
    assert_eq!(get.json()["found"], true);
}

#[tokio::test]
async fn clients_that_stall_cannot_hold_up_others_and_are_dropped_at_the_handshake_timeout() {
    let pki = pki::generate("Quorum test CA");
    let (_cluster, addr) = tls_leader(&pki, Auth::disabled(), Duration::from_millis(500)).await;

    // Thirty connections that never say anything.
    let mut stalled = Vec::new();
    for _ in 0..30 {
        stalled.push(TcpStream::connect(addr).await.unwrap());
    }
    // A real client is served straight away.
    let started = std::time::Instant::now();
    let r = https(
        addr,
        &pki.connector(),
        by_address(),
        "GET",
        "/health",
        &[],
        b"",
    )
    .await;
    assert_eq!(r.status, 200);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "a real client waited {:?} behind stalled ones",
        started.elapsed()
    );
    // The stalled ones are closed by the server once the handshake timeout has passed.
    for (i, tcp) in stalled.iter_mut().enumerate() {
        let mut buf = [0u8; 16];
        let closed = tokio::time::timeout(Duration::from_secs(5), tcp.read(&mut buf)).await;
        match closed {
            Ok(Ok(0)) | Ok(Err(_)) => {}
            other => panic!("stalled connection {i} was not closed: {other:?}"),
        }
    }
}

#[tokio::test]
async fn handshakes_beyond_the_limit_are_dropped_at_once_not_queued() {
    let pki = pki::generate("Quorum test CA");
    // A long timeout, so the stalled connections hold their slots for the whole test.
    let (_cluster, addr) = tls_leader(&pki, Auth::disabled(), Duration::from_secs(30)).await;
    let limit = node::tls::MAX_PENDING_HANDSHAKES;
    let over = 20;

    let mut conns = Vec::new();
    for _ in 0..limit + over {
        conns.push(TcpStream::connect(addr).await.unwrap());
    }
    // Give the accept loop time to look at every one of them.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut closed = 0;
    for tcp in conns.iter_mut() {
        let mut buf = [0u8; 1];
        // Still waiting for a handshake: nothing to read, the read times out. Dropped: EOF or reset.
        if let Ok(Ok(0) | Err(_)) =
            tokio::time::timeout(Duration::from_millis(20), tcp.read(&mut buf)).await
        {
            closed += 1;
        }
    }
    assert_eq!(
        closed, over,
        "exactly the {over} connections over the limit of {limit} should have been dropped"
    );
}

#[tokio::test]
async fn the_websocket_stream_upgrades_over_tls() {
    let pki = pki::generate("Quorum test CA");
    let (_cluster, addr) = tls_leader(&pki, Auth::disabled(), HANDSHAKE).await;

    let mut stream = connect(addr, &pki.connector(), by_address()).await.unwrap();
    stream
        .write_all(
            b"GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("the server answers the upgrade")
            .unwrap();
        assert!(
            n > 0,
            "closed before answering: {:?}",
            String::from_utf8_lossy(&head)
        );
        head.extend_from_slice(&buf[..n]);
    }
    let head = String::from_utf8_lossy(&head).to_lowercase();
    assert!(head.starts_with("http/1.1 101"), "{head}");
    assert!(head.contains("upgrade: websocket"), "{head}");
}

#[tokio::test]
async fn the_sdk_talks_https_when_told_to_and_otherwise_cannot_reach_a_tls_node() {
    let pki = pki::generate("Quorum test CA");
    let cluster = TestCluster::start(&[1, 2, 3]);
    cluster.wait_for_leader(SETTLE).await;
    let mut nodes = HashMap::new();
    for id in cluster.live_ids() {
        let addr = cluster
            .serve_https(
                id,
                Duration::from_secs(3),
                Auth::disabled(),
                pki.server_config(&format!("sdk{id}")),
                HANDSHAKE,
            )
            .await;
        // By name, so the certificate's DNS entry is what gets checked.
        nodes.insert(id, format!("localhost:{}", addr.port()));
    }
    let quick = ClientConfig {
        request_timeout: Duration::from_secs(2),
        max_attempts: 2,
        initial_backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(5),
        retry_unknown_writes: false,
        read_from_any_node: false,
        ..ClientConfig::default()
    };

    let trusting = QuorumClient::with_config(nodes.clone(), quick.clone())
        .with_tls(Some(pki.ca_pem.as_bytes()))
        .unwrap();
    trusting.put("k", "v").await.unwrap();
    assert_eq!(trusting.get("k").await.unwrap().as_deref(), Some("v"));
    assert_eq!(trusting.members().await.unwrap().len(), 3);

    // Plain HTTP to a TLS port, and HTTPS to a certificate no root vouches for: both fail.
    let plain = QuorumClient::with_config(nodes.clone(), quick.clone());
    assert!(
        plain.put("k", "x").await.is_err(),
        "plain HTTP reached a TLS node"
    );
    let no_ca = QuorumClient::with_config(nodes, quick)
        .with_tls(None)
        .unwrap();
    assert!(
        no_ca.put("k", "x").await.is_err(),
        "an unvouched certificate was accepted"
    );
    // Neither changed anything.
    assert_eq!(trusting.get("k").await.unwrap().as_deref(), Some("v"));
}
