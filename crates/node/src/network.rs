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

/// Spawns one long-lived task per outbound peer connection. Retries with a
/// fixed backoff if the peer isn't reachable yet (common at cluster startup,
/// when nodes race to come up) or if the connection later drops. Returns a
/// sender the rest of the node uses to queue outbound RpcMessages - the task
/// owns the actual socket and handles reconnects transparently, so callers
/// never need to know a reconnect happened.
///
/// The queue to the peer holds at most `capacity` messages. If the peer is down or
/// slow and the queue fills, the node drops further messages to it rather than
/// buffering them without limit; Raft tolerates lost messages, because the leader
/// resends on its next heartbeat.
///
/// With `tls` set the connection is mutual TLS: the peer must prove it holds a certificate from
/// the cluster CA for the host in `addr`, and is shown this node's.
pub fn spawn_outbound(
    self_id: NodeId,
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
            let conn = loop {
                let mut backoff = RETRY_UNREACHABLE;
                match dial(&addr, peer_id, tls.as_deref()).await {
                    Ok(mut c) => {
                        if c.send(&RpcMessage::Hello(self_id)).await.is_ok() {
                            info!(peer_id, %addr, "connected to peer");
                            warned = None;
                            break c;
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
                tokio::time::sleep(backoff).await;
            };

            if let Err(e) = drive_outbound(conn, &mut rx, peer_id, &inbox_tx).await {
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
) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            outgoing = rx.recv() => {
                match outgoing {
                    Some(msg) => conn.send(&msg).await?,
                    None => return Ok(()), // channel closed - node shutting down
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
/// `Hello(NodeId)` as its first frame - that's the only way we learn who's
/// calling, since raw TCP carries no identity. After the handshake, every
/// further frame from that connection is tagged with the now-known peer_id
/// and forwarded into the shared inbox.
///
/// With `tls` set, a connection must first complete a mutual-TLS handshake with a certificate
/// from the cluster CA; only then is its `Hello` read.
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

            let peer_id = match conn.recv().await {
                Ok(RpcMessage::Hello(id)) => id,
                _ => {
                    warn!(%peer_addr, "connection did not send Hello handshake, dropping");
                    return;
                }
            };
            info!(peer_id, %peer_addr, "accepted connection from peer");

            loop {
                match conn.recv().await {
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
