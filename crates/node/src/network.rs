use raft_core::{NodeId, RpcMessage};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use transport::{certificate_problem, Connection, PeerTls, TransportError};

/// Dials a peer: plain TCP, or mutual TLS when `tls` is set.
async fn dial(
    addr: &str,
    peer_id: NodeId,
    tls: Option<&PeerTls>,
) -> Result<Connection, TransportError> {
    match tls {
        Some(tls) => Connection::connect_tls(addr, Some(peer_id), tls).await,
        None => Connection::connect(addr, Some(peer_id)).await,
    }
}

/// Wraps an accepted socket: plain TCP, or the server side of a mutual-TLS handshake when `tls`
/// is set (a peer without a certificate from the cluster CA is refused here).
async fn accept(stream: TcpStream, tls: Option<&PeerTls>) -> Result<Connection, TransportError> {
    match tls {
        Some(tls) => Connection::accept_tls(stream, tls).await,
        None => Connection::from_stream(stream, None),
    }
}

/// How long to wait before dialing a peer again after it could not be reached.
const RETRY_UNREACHABLE: Duration = Duration::from_millis(500);
/// ... and after a certificate problem, which only a configuration change fixes.
const RETRY_CERTIFICATE_PROBLEM: Duration = Duration::from_secs(5);
/// How often an unchanged certificate problem is warned about again.
const REPEAT_CERTIFICATE_WARNING: Duration = Duration::from_secs(30);

/// What tells a connection that the peer TLS settings were replaced, if there are any.
type Replaced = Option<tokio::sync::watch::Receiver<u64>>;

fn watch_replacements(tls: Option<&PeerTls>) -> Replaced {
    tls.map(PeerTls::subscribe)
}

/// Returns once the peer TLS settings have been replaced; never without peer TLS.
async fn replaced(watch: &mut Replaced) {
    if let Some(watch) = watch {
        if watch.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

/// Spawns one long-lived task per outbound peer connection. Retries with a
/// fixed backoff if the peer isn't reachable yet (common at cluster startup,
/// when nodes race to come up) or if the connection later drops. Returns a
/// sender the rest of the node uses to queue outbound RpcMessages - the task
/// owns the actual socket and handles reconnects transparently, so callers
/// never need to know a reconnect happened. The task ends when the sender is dropped: the peer
/// was removed from the cluster, or never joined it.
///
/// `hello` is what it says first on every connection: which node this is, and what it supports.
///
/// The queue to the peer holds at most `capacity` messages. If the peer is down or
/// slow and the queue fills, the node drops further messages to it rather than
/// buffering them without limit; Raft tolerates lost messages, because the leader
/// resends on its next heartbeat.
///
/// With `tls` set the connection is mutual TLS: the peer must prove it holds a certificate from
/// the cluster CA for the host in `addr`, and is shown this node's. When the certificates are
/// replaced the connection is closed and made again, so it is checked against the new trust.
pub fn spawn_outbound(
    hello: RpcMessage,
    peer_id: NodeId,
    addr: String,
    inbox_tx: mpsc::Sender<(NodeId, RpcMessage)>,
    capacity: usize,
    tls: Option<Arc<PeerTls>>,
) -> mpsc::Sender<RpcMessage> {
    let (tx, mut rx) = mpsc::channel::<RpcMessage>(capacity);

    tokio::spawn(async move {
        // The certificate problem last warned about, and when: repeated, but not twice a second.
        let mut warned: Option<(String, tokio::time::Instant)> = None;
        loop {
            let (conn, mut changes) = loop {
                if rx.is_closed() {
                    return; // the node no longer talks to this peer
                }
                // Watched from before the handshake: a replacement during it is not missed.
                let mut changes = watch_replacements(tls.as_deref());
                let mut backoff = RETRY_UNREACHABLE;
                match dial(&addr, peer_id, tls.as_deref()).await {
                    Ok(mut c) => {
                        if c.send(&hello).await.is_ok() {
                            info!(peer_id, %addr, "connected to peer");
                            warned = None;
                            break (c, changes);
                        }
                    }
                    Err(e) => match certificate_problem(&e) {
                        // Not the network: a misconfiguration that retrying will not fix. Say
                        // what is wrong where an operator will see it, and retry less often.
                        Some(problem) => {
                            backoff = RETRY_CERTIFICATE_PROBLEM;
                            let due = warned.as_ref().is_none_or(|(last, at)| {
                                *last != problem || at.elapsed() >= REPEAT_CERTIFICATE_WARNING
                            });
                            if due {
                                warn!(peer_id, %addr, %problem, "cannot talk to peer: certificate problem");
                                warned = Some((problem, tokio::time::Instant::now()));
                            }
                        }
                        None => debug!(peer_id, %addr, error = %e, "peer unreachable, retrying"),
                    },
                }
                // New certificates may be what fixes it: try them at once.
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = replaced(&mut changes) => {}
                }
            };

            if let Err(e) = drive_outbound(conn, &mut rx, peer_id, &inbox_tx, &mut changes).await {
                warn!(peer_id, error = %e, "outbound connection to peer lost, reconnecting");
            }
        }
    });

    tx
}

/// Drives one live connection: forwards queued outbound messages to the peer
/// AND reads whatever the peer sends back on the same duplex socket, tagging
/// incoming messages with `peer_id` (known for certain, since we dialed them).
async fn drive_outbound(
    mut conn: Connection,
    rx: &mut mpsc::Receiver<RpcMessage>,
    peer_id: NodeId,
    inbox_tx: &mpsc::Sender<(NodeId, RpcMessage)>,
    changes: &mut Replaced,
) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            _ = replaced(changes) => {
                info!(peer_id, "peer certificates replaced; connecting to the peer again");
                return Ok(());
            }
            outgoing = rx.recv() => {
                match outgoing {
                    Some(msg) => conn.send(&msg).await?,
                    None => return Ok(()), // the node no longer talks to this peer
                }
            }
            incoming = conn.recv() => {
                // Waiting for room here is deliberate backpressure: while the node
                // is behind, this connection is simply not read, and TCP flow
                // control slows the peer down instead of memory filling up.
                inbox_tx.send((peer_id, incoming?)).await.ok();
            }
        }
    }
}

/// Accept loop for inbound peer connections. Each connection must send a
/// `Hello` as its first frame - that's the only way we learn who's
/// calling, since raw TCP carries no identity. After the handshake, every
/// further frame from that connection is tagged with the now-known peer_id
/// and forwarded into the shared inbox.
///
/// With `tls` set, a connection must first complete a mutual-TLS handshake with a certificate
/// from the cluster CA; only then is its `Hello` read, and it must name the node the certificate
/// is for. A node cannot dial in under another node's id. When the certificates are replaced,
/// every connection accepted before is closed: the peer dials again and is checked against the
/// new trust, so a certificate that is no longer trusted does not keep an old connection.
pub async fn run_accept_loop(
    listener: TcpListener,
    inbox_tx: mpsc::Sender<(NodeId, RpcMessage)>,
    tls: Option<Arc<PeerTls>>,
) {
    loop {
        let (stream, peer_addr) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                warn!(error = %e, "accept failed");
                continue;
            }
        };
        let inbox_tx = inbox_tx.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            let mut changes = watch_replacements(tls.as_deref());
            let mut conn = match accept(stream, tls.as_deref()).await {
                Ok(c) => c,
                Err(e) => {
                    match certificate_problem(&e) {
                        Some(problem) => warn!(%peer_addr, %problem, "refused a peer connection"),
                        None => warn!(%peer_addr, error = %e, "refused a peer connection"),
                    }
                    return;
                }
            };

            let (peer_id, hello) = match conn.recv().await {
                Ok(hello @ RpcMessage::Hello { node_id, .. }) => (node_id, hello),
                _ => {
                    warn!(%peer_addr, "connection did not send Hello handshake, dropping");
                    return;
                }
            };
            if let Some(certified) = conn.certified_node_id() {
                if certified != peer_id {
                    warn!(
                        %peer_addr,
                        claimed = peer_id,
                        certified,
                        "refused a peer connection: it says it is node {peer_id} but its \
                         certificate is node {certified}'s"
                    );
                    return;
                }
            }
            info!(peer_id, %peer_addr, "accepted connection from peer");
            // It also says what the peer supports.
            inbox_tx.send((peer_id, hello)).await.ok();

            loop {
                let received = tokio::select! {
                    _ = replaced(&mut changes) => {
                        info!(peer_id, "peer certificates replaced; closing a connection made before");
                        return;
                    }
                    received = conn.recv() => received,
                };
                match received {
                    Ok(msg) => {
                        // Backpressure, as above: not reading while the node is
                        // behind makes TCP slow the sender down.
                        inbox_tx.send((peer_id, msg)).await.ok();
                    }
                    Err(e) => {
                        warn!(peer_id, error = %e, "inbound connection closed");
                        return;
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::RequestVoteRequest;
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
        KeyUsagePurpose, SanType,
    };

    struct Ca {
        cert: rcgen::Certificate,
        key: KeyPair,
        pem: String,
    }

    fn ca() -> Ca {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        let cert = params.self_signed(&key).unwrap();
        let pem = cert.pem();
        Ca { cert, key, pem }
    }

    fn node_tls(ca: &Ca, id: NodeId) -> PeerTls {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .subject_alt_names
            .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
        params.subject_alt_names.push(SanType::URI(
            format!("{}{id}", transport::NODE_ID_URI_PREFIX)
                .try_into()
                .unwrap(),
        ));
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
        PeerTls::from_pem(
            ca.pem.as_bytes(),
            cert.pem().as_bytes(),
            key.serialize_pem().as_bytes(),
        )
        .unwrap()
    }

    fn vote(candidate_id: NodeId) -> RpcMessage {
        RpcMessage::RequestVote(RequestVoteRequest {
            term: 9,
            candidate_id,
            last_log_index: 0,
            last_log_term: 0,
        })
    }

    fn hello(node_id: NodeId) -> RpcMessage {
        RpcMessage::Hello {
            node_id,
            supports: 5,
            allows: 4,
        }
    }

    /// Dials node 1's accept loop with `tls`, says `Hello(claimed)`, then sends a vote request.
    async fn dial_and_send(addr: &str, tls: &PeerTls, claimed: NodeId) {
        let mut conn = Connection::connect_tls(addr, Some(1), tls).await.unwrap();
        conn.send(&hello(claimed)).await.unwrap();
        let _ = conn.send(&vote(claimed)).await;
    }

    #[tokio::test]
    async fn a_peer_cannot_dial_in_under_another_nodes_id() {
        let ca = ca();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (inbox_tx, mut inbox_rx) = mpsc::channel(16);
        tokio::spawn(run_accept_loop(
            listener,
            inbox_tx,
            Some(Arc::new(node_tls(&ca, 1))),
        ));

        // Node 3's certificate, claiming to be node 2: nothing gets through.
        dial_and_send(&addr, &node_tls(&ca, 3), 2).await;
        let nothing = tokio::time::timeout(Duration::from_millis(500), inbox_rx.recv()).await;
        assert!(nothing.is_err(), "got {nothing:?}");

        // Node 2's certificate, as node 2: delivered, tagged with node 2, first of all what it
        // supports.
        dial_and_send(&addr, &node_tls(&ca, 2), 2).await;
        let (from, msg) = tokio::time::timeout(Duration::from_secs(5), inbox_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from, 2);
        assert_eq!(format!("{msg:?}"), format!("{:?}", hello(2)));
        let (from, msg) = tokio::time::timeout(Duration::from_secs(5), inbox_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from, 2);
        assert!(matches!(msg, RpcMessage::RequestVote(req) if req.candidate_id == 2));
    }

    #[tokio::test]
    async fn a_peer_that_is_no_longer_needed_is_not_connected_to_again() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (inbox_tx, _inbox_rx) = mpsc::channel(16);
        let outbox = spawn_outbound(hello(1), 2, addr.clone(), inbox_tx.clone(), 16, None);
        let (first, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("it connects")
            .unwrap();
        drop(outbox);
        let again = tokio::time::timeout(Duration::from_secs(1), listener.accept()).await;
        assert!(again.is_err(), "it connected again");
        drop(first);

        // Nor is one that cannot be reached dialed for ever.
        drop(listener);
        drop(spawn_outbound(
            hello(1),
            2,
            addr.clone(),
            inbox_tx,
            16,
            None,
        ));
        tokio::time::sleep(Duration::from_millis(700)).await;
        let listener = TcpListener::bind(&addr).await.unwrap();
        let again = tokio::time::timeout(Duration::from_secs(1), listener.accept()).await;
        assert!(again.is_err(), "it is still being dialed");
    }

    #[tokio::test]
    async fn replaced_certificates_make_both_ends_connect_again() {
        let ca = ca();
        // Node 2's side: accepts, counts connections, keeps each open until the other end closes.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server_tls = node_tls(&ca, 2);
        let (accepted_tx, mut accepted) = mpsc::channel::<()>(16);
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let (tls, accepted_tx) = (server_tls.clone(), accepted_tx.clone());
                tokio::spawn(async move {
                    let mut conn = Connection::accept_tls(tcp, &tls).await.unwrap();
                    accepted_tx.send(()).await.unwrap();
                    while conn.recv().await.is_ok() {}
                });
            }
        });

        // Node 1 dials node 2.
        let ours = Arc::new(node_tls(&ca, 1));
        let (inbox_tx, _inbox_rx) = mpsc::channel(16);
        let _outbox = spawn_outbound(hello(1), 2, addr, inbox_tx, 16, Some(ours.clone()));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), accepted.recv())
                .await
                .is_ok(),
            "node 1 connects"
        );
        let quiet = tokio::time::timeout(Duration::from_millis(300), accepted.recv()).await;
        assert!(quiet.is_err(), "and stays connected");

        // Node 1 is given a new certificate: it connects again, with it.
        ours.replace_with(&node_tls(&ca, 1));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), accepted.recv())
                .await
                .is_ok(),
            "node 1 connects again"
        );
    }
}
