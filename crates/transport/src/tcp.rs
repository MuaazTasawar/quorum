use crate::codec::{read_frame, write_frame, CodecError};
use raft_core::{NodeId, RpcMessage};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};

/// How long to wait for a peer to take a connection. A machine that is off does not refuse it, and
/// the system goes on trying for minutes, less and less often: by then the machine may be back.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// A connection is given up once what was sent on it has gone unconfirmed for this long. After a
/// network failure the system resends on the old connection at intervals that double up to two
/// minutes, so a node that can be reached again would long go without hearing from its peers;
/// a new connection is tried twice a second.
const DEAD_AFTER: Duration = Duration::from_secs(5);

/// Connects to `addr`, with the settings of [`prepare`].
pub(crate) async fn dial(addr: &str) -> std::io::Result<TcpStream> {
    let addresses = tokio::time::timeout(CONNECT_TIMEOUT, tokio::net::lookup_host(addr))
        .await
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
    dial_any(addresses).await
}

/// Connects to the first of the `addresses` of one host that takes the connection. Each has its
/// own time: one that does not answer must not use up that of the next.
async fn dial_any(addresses: impl Iterator<Item = SocketAddr>) -> std::io::Result<TcpStream> {
    let mut failed = std::io::Error::from(std::io::ErrorKind::AddrNotAvailable);
    for address in addresses {
        match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address)).await {
            Ok(Ok(stream)) => {
                prepare(&stream)?;
                return Ok(stream);
            }
            Ok(Err(e)) => failed = e,
            Err(_) => failed = std::io::ErrorKind::TimedOut.into(),
        }
    }
    Err(failed)
}

/// The settings of every peer connection, dialed or accepted.
pub(crate) fn prepare(stream: &TcpStream) -> std::io::Result<()> {
    // Disable Nagle's algorithm: Raft RPCs are small and latency-sensitive (an election or a
    // client write is blocked on this round-trip), so frames are sent immediately rather than
    // batched with a delay.
    stream.set_nodelay(true)?;
    let socket = socket2::SockRef::from(stream);
    // Also notices a dead peer on a connection that only the peer sends on.
    let probes = socket2::TcpKeepalive::new()
        .with_time(DEAD_AFTER)
        .with_interval(Duration::from_secs(1));
    socket.set_tcp_keepalive(&probes)?;
    // Elsewhere the system's own limit applies, about 20 seconds on Windows.
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(DEAD_AFTER))?;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("codec error: {0}")]
    Codec(#[from] CodecError),
    #[error("connection closed by peer")]
    ConnectionClosed,
    #[error("the TLS handshake did not finish in time")]
    HandshakeTimeout,
    #[error("cannot verify a peer at {0:?}: no usable host name or IP address in it")]
    BadPeerAddress(String),
    #[error("the peer's certificate is node {found}'s, not node {expected}'s")]
    CertificateNodeId { expected: NodeId, found: NodeId },
    #[error("the peer's certificate cannot be tied to a node: {0}")]
    CertificateWithoutNodeId(String),
}

/// What a connection reads and writes: plain TCP, or TLS over TCP.
pub trait PeerStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PeerStream for T {}

/// A single peer connection. Raft is chatty (heartbeats on every election
/// timeout interval, from every node to every other node) so connections are
/// meant to be held open and reused, not established fresh per-RPC - the node
/// crate owns a long-lived `Connection` per peer rather than dialing per message.
pub struct Connection {
    stream: Box<dyn PeerStream>,
    /// The peer this connection talks to, mainly for logging/debugging -
    /// nothing in the wire protocol itself depends on it.
    pub peer_id: Option<NodeId>,
    /// The node id the peer's certificate is for, on a mutual-TLS connection; `None` on
    /// plain TCP, where nothing proves who the peer is.
    certified_id: Option<NodeId>,
}

impl Connection {
    /// Dials out to a peer. `peer_id` is optional at connect time since the
    /// caller may be dialing by address before formal cluster membership is
    /// confirmed (e.g. during initial cluster bootstrap).
    pub async fn connect(addr: &str, peer_id: Option<NodeId>) -> Result<Self, TransportError> {
        Ok(Self::over(dial(addr).await?, peer_id))
    }

    /// A connection over any stream: used for TLS (see [`crate::tls`]), where the stream is
    /// the TLS session rather than the socket underneath it.
    pub fn over(stream: impl PeerStream + 'static, peer_id: Option<NodeId>) -> Self {
        Self {
            stream: Box::new(stream),
            peer_id,
            certified_id: None,
        }
    }

    /// Records the node id the peer's certificate proved.
    pub(crate) fn certified(mut self, id: NodeId) -> Self {
        self.certified_id = Some(id);
        self
    }

    /// The node id the peer proved with its certificate (mutual TLS only). A peer that says
    /// it is another node (in its `Hello`, or in a message) must not be believed.
    pub fn certified_node_id(&self) -> Option<NodeId> {
        self.certified_id
    }

    /// Wraps an already-accepted inbound `TcpStream` (from a listener) as a
    /// `Connection`, symmetric with `connect` for outbound.
    pub fn from_stream(stream: TcpStream, peer_id: Option<NodeId>) -> Result<Self, TransportError> {
        prepare(&stream)?;
        Ok(Self::over(stream, peer_id))
    }

    pub async fn send(&mut self, msg: &RpcMessage) -> Result<(), TransportError> {
        write_frame(&mut self.stream, msg).await?;
        Ok(())
    }

    pub async fn recv(&mut self) -> Result<RpcMessage, TransportError> {
        read_frame(&mut self.stream)
            .await?
            .ok_or(TransportError::ConnectionClosed)
    }
}

/// Binds a listener for incoming peer connections. The node crate's cluster
/// wiring (Phase 6) owns the accept loop; this just provides the bound socket,
/// keeping `transport` free of any Raft state/logic - it only ever moves bytes.
pub async fn bind(addr: &str) -> Result<TcpListener, TransportError> {
    let listener = TcpListener::bind(addr).await?;
    Ok(listener)
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{RequestVoteRequest, RpcMessage};

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn both_ends_give_up_a_dead_connection_within_seconds() {
        let listener = bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let dialed = dial(&addr).await.unwrap();
        let (accepted, _) = listener.accept().await.unwrap();
        prepare(&accepted).unwrap();
        for stream in [&dialed, &accepted] {
            let socket = socket2::SockRef::from(stream);
            assert_eq!(socket.tcp_user_timeout().unwrap(), Some(DEAD_AFTER));
            assert!(socket.keepalive().unwrap());
            assert_eq!(socket.tcp_keepalive_time().unwrap(), DEAD_AFTER);
            assert!(stream.nodelay().unwrap());
        }
    }

    #[tokio::test]
    async fn a_host_whose_first_address_does_not_answer_is_reached_at_the_next() {
        let listener = bind("127.0.0.1:0").await.unwrap();
        let sound = listener.local_addr().unwrap();
        // Reserved for documentation: nobody is there, and nobody says so.
        let silent = "192.0.2.1:7000".parse().unwrap();
        let stream = dial_any([silent, sound].into_iter()).await.unwrap();
        assert_eq!(stream.peer_addr().unwrap(), sound);
        assert!(dial_any([silent].into_iter()).await.is_err());
        assert!(dial_any([].into_iter()).await.is_err());
    }

    #[tokio::test]
    async fn connection_round_trips_a_message_over_real_tcp() {
        let listener = bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut conn = Connection::from_stream(stream, None).unwrap();
            conn.recv().await.unwrap()
        });

        let mut client = Connection::connect(&addr, Some(1)).await.unwrap();
        let msg = RpcMessage::RequestVote(RequestVoteRequest {
            term: 3,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        });
        client.send(&msg).await.unwrap();

        let received = server.await.unwrap();
        match received {
            RpcMessage::RequestVote(req) => assert_eq!(req.term, 3),
            _ => panic!("wrong variant received"),
        }
    }
}
