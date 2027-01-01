//! The settings of every connection a client opens to the HTTP API, over HTTPS or plain HTTP.

use std::time::Duration;
use tokio::net::TcpStream;

/// A connection this quiet is checked: the system asks the client's machine whether it is still
/// there. An idle client whose machine answers keeps its connection for as long as it likes.
const QUIET_BEFORE_CHECK: Duration = Duration::from_secs(60);
/// The time between two such questions. Linux closes the connection after nine without an answer,
/// Windows after ten.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// Applied to each connection as it is accepted. A failure is not worth losing the client for.
pub fn prepare(stream: &TcpStream) {
    // Otherwise the first answer on a connection waits about 40 ms for the client's machine to
    // confirm the end of the handshake.
    let _ = stream.set_nodelay(true);
    // A client that loses its power or its network says no goodbye. Without these checks its
    // connection, and the memory and the file descriptor behind it, would be kept for ever.
    let checks = socket2::TcpKeepalive::new()
        .with_time(QUIET_BEFORE_CHECK)
        .with_interval(CHECK_INTERVAL);
    let _ = socket2::SockRef::from(stream).set_tcp_keepalive(&checks);
}

#[cfg(test)]
pub(crate) fn assert_prepared(stream: &TcpStream) {
    assert!(stream.nodelay().unwrap(), "answers are sent at once");
    let socket = socket2::SockRef::from(stream);
    assert!(socket.keepalive().unwrap(), "a vanished client is noticed");
    #[cfg(target_os = "linux")]
    {
        assert_eq!(socket.tcp_keepalive_time().unwrap(), QUIET_BEFORE_CHECK);
        assert_eq!(socket.tcp_keepalive_interval().unwrap(), CHECK_INTERVAL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn a_connection_answers_at_once_and_notices_a_vanished_client() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let (_client, (stream, _)) = (client.unwrap(), accepted.unwrap());
        prepare(&stream);
        assert_prepared(&stream);
    }
}
