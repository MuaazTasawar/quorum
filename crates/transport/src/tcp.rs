use crate::codec::{read_frame, write_frame, CodecError};
use raft_core::{NodeId, RpcMessage};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};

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
        let stream = TcpStream::connect(addr).await?;
        // Disable Nagle's algorithm: Raft RPCs are small and latency-sensitive
        // (an election or a client write is blocked on this round-trip), so we
        // want frames sent immediately rather than batched with a delay.
        stream.set_nodelay(true)?;
        Ok(Self::over(stream, peer_id))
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
        stream.set_nodelay(true)?;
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
