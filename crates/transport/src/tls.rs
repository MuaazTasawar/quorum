//! Mutual TLS for the Raft peer port.
//!
//! Without it, anyone who can reach a node's Raft port can read the replicated log off the wire,
//! and can speak the protocol: send a `Hello` and a vote request or an `AppendEntries` and be
//! believed. With it, every peer connection is TLS 1.2 or 1.3 and **both** ends prove themselves:
//!
//! * the dialing node checks that the node it reached holds a certificate signed by the cluster
//!   CA and valid for the host name or IP address it dialed (as in `QUORUM_PEERS`);
//! * the accepting node checks that the dialing node presents a certificate signed by the same CA.
//!   A connection without one, or with one from any other CA, is dropped before a single Raft
//!   message is read.
//!
//! So a node's certificate is both a server and a client certificate: it needs the `serverAuth`
//! and `clientAuth` extended key usages, and the names its peers dial it by.
//!
//! Trust is the cluster CA: any holder of a certificate it signed is a cluster member. Keep that
//! CA for the cluster alone, not shared with anything else.

use crate::tcp::{Connection, TransportError};
use raft_core::NodeId;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// How long a peer gets to finish the TLS handshake before the connection is dropped.
pub const DEFAULT_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The ALPN protocol both ends offer, so a peer connection can never be mistaken for anything
/// else (an HTTPS client that reaches the Raft port by mistake, say).
pub const PEER_ALPN: &[u8] = b"quorum-raft/1";

/// A peer-TLS setting that cannot be used. The message names the file and the problem, and never
/// quotes the file's contents.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct PeerTlsError(String);

fn fail<T>(message: impl Into<String>) -> Result<T, PeerTlsError> {
    Err(PeerTlsError(message.into()))
}

/// The TLS settings of one node for talking to its peers: as a client (dialing) and as a server
/// (accepting), with the same certificate and the same trusted CA. Cheap to clone.
#[derive(Clone)]
pub struct PeerTls {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
    handshake_timeout: Duration,
}

impl std::fmt::Debug for PeerTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerTls")
            .field("handshake_timeout", &self.handshake_timeout)
            .finish_non_exhaustive()
    }
}

impl PeerTls {
    /// Reads the cluster CA certificate(s), this node's certificate chain (its own certificate
    /// first) and its private key from PEM files.
    pub fn from_files(ca: &Path, cert: &Path, key: &Path) -> Result<Self, PeerTlsError> {
        let read = |what: &str, path: &Path| {
            std::fs::read(path).map_err(|e| {
                PeerTlsError(format!(
                    "cannot read the {what} file {}: {e}",
                    path.display()
                ))
            })
        };
        let (ca_pem, cert_pem, key_pem) = (
            read("peer CA", ca)?,
            read("peer certificate", cert)?,
            read("peer key", key)?,
        );
        Self::from_pem(&ca_pem, &cert_pem, &key_pem).map_err(|e| {
            PeerTlsError(format!(
                "{e} (CA {}, certificate {}, key {})",
                ca.display(),
                cert.display(),
                key.display()
            ))
        })
    }

    /// The same, from PEM text already in memory.
    pub fn from_pem(ca_pem: &[u8], cert_pem: &[u8], key_pem: &[u8]) -> Result<Self, PeerTlsError> {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem) {
            let cert =
                cert.map_err(|e| PeerTlsError(format!("the CA file is not valid PEM: {e}")))?;
            roots.add(cert).map_err(|e| {
                PeerTlsError(format!("the CA file holds an unusable certificate: {e}"))
            })?;
        }
        if roots.is_empty() {
            return fail("the CA file holds no certificate");
        }
        let roots = Arc::new(roots);

        let certs = CertificateDer::pem_slice_iter(cert_pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PeerTlsError(format!("the certificate file is not valid PEM: {e}")))?;
        if certs.is_empty() {
            return fail("the certificate file holds no certificate");
        }
        let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| {
            PeerTlsError(format!("cannot read a private key from the key file: {e}"))
        })?;

        let provider = Arc::new(rustls::crypto::ring::default_provider());

        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(|e| PeerTlsError(format!("cannot check peers against the CA: {e}")))?;
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| PeerTlsError(format!("TLS protocol versions: {e}")))?
            .with_client_cert_verifier(verifier)
            // Also checks that the key belongs to the certificate.
            .with_single_cert(certs.clone(), key.clone_key())
            .map_err(|e| {
                PeerTlsError(format!(
                    "the certificate and the key cannot be used together: {e}"
                ))
            })?;
        server.alpn_protocols = vec![PEER_ALPN.to_vec()];

        let mut client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| PeerTlsError(format!("TLS protocol versions: {e}")))?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .map_err(|e| {
                PeerTlsError(format!(
                    "the certificate and the key cannot be used together: {e}"
                ))
            })?;
        client.alpn_protocols = vec![PEER_ALPN.to_vec()];

        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
            handshake_timeout: DEFAULT_PEER_HANDSHAKE_TIMEOUT,
        })
    }

    /// Replaces the handshake timeout (tests use a short one).
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    pub fn handshake_timeout(&self) -> Duration {
        self.handshake_timeout
    }
}

/// The name a dialed peer's certificate must be valid for: the host part of `addr`
/// (`host:port`, `1.2.3.4:port` or `[::1]:port`), as a DNS name or an IP address.
pub fn server_name_of(addr: &str) -> Result<ServerName<'static>, TransportError> {
    let bad = || TransportError::BadPeerAddress(addr.to_string());
    let host = if let Some(rest) = addr.strip_prefix('[') {
        rest.split_once(']').map(|(host, _)| host).ok_or_else(bad)?
    } else {
        match addr.rsplit_once(':') {
            Some((host, _port)) => host,
            None => addr,
        }
    };
    if host.is_empty() {
        return Err(bad());
    }
    ServerName::try_from(host.to_string()).map_err(|_| bad())
}

/// Why a peer TLS handshake failed, in an operator's words, when the reason is trust (a
/// certificate) rather than the network; `None` for anything else (refused, timed out, ...).
///
/// A certificate problem is a misconfiguration that retrying will not fix, so it deserves a
/// warning, unlike a peer that is simply not up yet. The side that checks a certificate knows
/// exactly what is wrong with it; the side whose certificate was refused only gets a TLS alert.
pub fn certificate_problem(error: &TransportError) -> Option<String> {
    use rustls::{AlertDescription as Alert, CertificateError as Cert, Error};
    let TransportError::Io(io) = error else {
        return None;
    };
    let tls = io.get_ref()?.downcast_ref::<Error>()?;
    let problem = match tls {
        Error::InvalidCertificate(why) => match why {
            Cert::UnknownIssuer | Cert::BadSignature => {
                "its certificate is not signed by this cluster's CA".to_string()
            }
            Cert::NotValidForName | Cert::NotValidForNameContext { .. } => {
                "its certificate is not issued for the name it was reached by (see QUORUM_PEERS)"
                    .to_string()
            }
            Cert::Expired
            | Cert::ExpiredContext { .. }
            | Cert::NotValidYet
            | Cert::NotValidYetContext { .. } => {
                "its certificate has expired or is not valid yet".to_string()
            }
            Cert::InvalidPurpose | Cert::InvalidPurposeContext { .. } => {
                "its certificate is not allowed for this use (a node certificate needs both \
                 serverAuth and clientAuth)"
                    .to_string()
            }
            other => format!("its certificate was rejected ({other:?})"),
        },
        Error::NoCertificatesPresented => "it presented no certificate".to_string(),
        Error::AlertReceived(
            alert @ (Alert::BadCertificate
            | Alert::UnknownCA
            | Alert::DecryptError
            | Alert::CertificateExpired
            | Alert::CertificateUnknown
            | Alert::UnsupportedCertificate
            | Alert::CertificateRequired
            | Alert::AccessDenied),
        ) => format!(
            "it rejected this node's certificate ({alert:?}); most likely the two nodes do not \
             share a cluster CA"
        ),
        _ => return None,
    };
    Some(problem)
}

impl Connection {
    /// Dials a peer and completes a mutual-TLS handshake with it: the peer must hold a
    /// certificate from the cluster CA valid for the host in `addr`, and is shown ours.
    pub async fn connect_tls(
        addr: &str,
        peer_id: Option<NodeId>,
        tls: &PeerTls,
    ) -> Result<Self, TransportError> {
        let name = server_name_of(addr)?;
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;
        let connector = TlsConnector::from(tls.client.clone());
        let stream = tokio::time::timeout(tls.handshake_timeout, connector.connect(name, tcp))
            .await
            .map_err(|_| TransportError::HandshakeTimeout)??;
        Ok(Self::over(stream, peer_id))
    }

    /// Completes the server side of a mutual-TLS handshake on an accepted socket. A peer that
    /// presents no certificate, or one the cluster CA did not sign, is refused here.
    pub async fn accept_tls(stream: TcpStream, tls: &PeerTls) -> Result<Self, TransportError> {
        stream.set_nodelay(true)?;
        let acceptor = TlsAcceptor::from(tls.server.clone());
        let stream = tokio::time::timeout(tls.handshake_timeout, acceptor.accept(stream))
            .await
            .map_err(|_| TransportError::HandshakeTimeout)??;
        Ok(Self::over(stream, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcp::bind;
    use raft_core::{RequestVoteRequest, RpcMessage};
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
        KeyUsagePurpose, SanType,
    };
    use tokio::io::AsyncWriteExt;

    struct Ca {
        cert: rcgen::Certificate,
        key: KeyPair,
    }

    fn ca(name: &str) -> Ca {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.distinguished_name.push(DnType::CommonName, name);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let cert = params.self_signed(&key).unwrap();
        Ca { cert, key }
    }

    /// A node certificate (server + client) for `names`, signed by `ca`.
    fn node_pem(ca: &Ca, names: &[&str], usages: Vec<ExtendedKeyUsagePurpose>) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let dns: Vec<String> = names
            .iter()
            .filter(|n| n.parse::<std::net::IpAddr>().is_err())
            .map(|n| n.to_string())
            .collect();
        let mut params = CertificateParams::new(dns).unwrap();
        for n in names {
            if let Ok(ip) = n.parse() {
                params.subject_alt_names.push(SanType::IpAddress(ip));
            }
        }
        params.extended_key_usages = usages;
        let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    fn both() -> Vec<ExtendedKeyUsagePurpose> {
        vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ]
    }

    fn peer_tls(ca: &Ca, names: &[&str]) -> PeerTls {
        let (cert, key) = node_pem(ca, names, both());
        PeerTls::from_pem(ca.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes())
            .unwrap()
            .with_handshake_timeout(Duration::from_secs(5))
    }

    fn vote(term: u64) -> RpcMessage {
        RpcMessage::RequestVote(RequestVoteRequest {
            term,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        })
    }

    /// Accepts one connection with `server` TLS and returns the first message it receives.
    async fn serve_one(
        server: PeerTls,
    ) -> (
        String,
        tokio::task::JoinHandle<Result<RpcMessage, TransportError>>,
    ) {
        let listener = bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut conn = Connection::accept_tls(tcp, &server).await?;
            conn.recv().await
        });
        (format!("{port}"), task)
    }

    #[tokio::test]
    async fn two_nodes_of_one_cluster_talk_over_mutual_tls() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, &["localhost", "127.0.0.1"])).await;
        let client = peer_tls(&ca, &["localhost", "127.0.0.1"]);

        for addr in [format!("127.0.0.1:{port}")] {
            let mut conn = Connection::connect_tls(&addr, Some(2), &client)
                .await
                .unwrap();
            conn.send(&vote(7)).await.unwrap();
        }
        match server.await.unwrap().unwrap() {
            RpcMessage::RequestVote(req) => assert_eq!(req.term, 7),
            other => panic!("wrong message {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_peer_is_reached_by_host_name_as_well_as_by_address() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, &["localhost"])).await;
        let client = peer_tls(&ca, &["localhost"]);
        let mut conn = Connection::connect_tls(&format!("localhost:{port}"), None, &client)
            .await
            .unwrap();
        conn.send(&vote(1)).await.unwrap();
        assert!(server.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_dialer_without_a_certificate_is_refused_before_any_message_is_read() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, &["127.0.0.1"])).await;

        // A client that trusts the cluster CA but has no certificate of its own.
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(ca.cert.pem().as_bytes()).unwrap())
            .unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![PEER_ALPN.to_vec()];
        let tcp = TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        if let Ok(stream) = TlsConnector::from(Arc::new(config))
            .connect(server_name_of("127.0.0.1:1").unwrap(), tcp)
            .await
        {
            let mut conn = Connection::over(stream, None);
            let _ = conn.send(&vote(1)).await;
        }
        assert!(
            server.await.unwrap().is_err(),
            "a peer with no certificate must not get a message through"
        );
    }

    #[tokio::test]
    async fn a_dialer_with_a_certificate_from_another_ca_is_refused() {
        let ours = ca("cluster");
        let theirs = ca("intruder");
        let (port, server) = serve_one(peer_tls(&ours, &["127.0.0.1"])).await;
        // The intruder trusts our CA (it can verify us) but its own certificate is from its CA.
        let (cert, key) = node_pem(&theirs, &["127.0.0.1"], both());
        let intruder =
            PeerTls::from_pem(ours.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes()).unwrap();
        if let Ok(mut conn) =
            Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &intruder).await
        {
            let _ = conn.send(&vote(1)).await;
        }
        assert!(server.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn a_dialer_refuses_a_node_whose_certificate_another_ca_signed() {
        let ours = ca("cluster");
        let theirs = ca("impostor");
        let (port, _server) = serve_one(peer_tls(&theirs, &["127.0.0.1"])).await;
        let client = peer_tls(&ours, &["127.0.0.1"]);
        let result = Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &client).await;
        assert!(result.is_err(), "an impostor node must not be talked to");
    }

    #[tokio::test]
    async fn a_certificate_from_another_ca_is_explained_on_both_sides() {
        // Same name as ours, as two certgen CAs are: the check then fails on the signature.
        for theirs_name in ["impostor", "cluster"] {
            let ours = ca("cluster");
            let theirs = ca(theirs_name);
            let (port, server) = serve_one(peer_tls(&theirs, &["127.0.0.1"])).await;
            let client = peer_tls(&ours, &["127.0.0.1"]);
            let dialed = Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &client).await;
            let dialer_saw = certificate_problem(&dialed.err().unwrap()).unwrap();
            assert_eq!(
                dialer_saw, "its certificate is not signed by this cluster's CA",
                "CA named {theirs_name}"
            );
            // The node with the foreign certificate only learns that it was refused.
            let server_saw = certificate_problem(&server.await.unwrap().unwrap_err()).unwrap();
            assert!(
                server_saw.starts_with("it rejected this node's certificate"),
                "{server_saw}"
            );
        }
    }

    #[tokio::test]
    async fn a_certificate_for_another_name_is_explained() {
        let ca = ca("cluster");
        let (port, _server) = serve_one(peer_tls(&ca, &["node7.internal"])).await;
        let client = peer_tls(&ca, &["127.0.0.1"]);
        let error = Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &client)
            .await
            .err()
            .unwrap();
        assert!(certificate_problem(&error)
            .unwrap()
            .contains("not issued for the name it was reached by"));
    }

    #[tokio::test]
    async fn network_failures_are_not_certificate_problems() {
        let ca = ca("cluster");
        let client = peer_tls(&ca, &["127.0.0.1"]);
        let closed = {
            let listener = bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().port()
        };
        let refused = Connection::connect_tls(&format!("127.0.0.1:{closed}"), None, &client)
            .await
            .err()
            .unwrap();
        assert_eq!(certificate_problem(&refused), None);
        assert_eq!(certificate_problem(&TransportError::HandshakeTimeout), None);
        assert_eq!(certificate_problem(&TransportError::ConnectionClosed), None);
    }

    #[tokio::test]
    async fn a_dialer_refuses_a_certificate_for_another_name() {
        let ca = ca("cluster");
        let (port, _server) = serve_one(peer_tls(&ca, &["node7.internal"])).await;
        let client = peer_tls(&ca, &["127.0.0.1"]);
        let result = Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &client).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn a_server_only_certificate_cannot_be_used_to_dial() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, &["127.0.0.1"])).await;
        let (cert, key) = node_pem(
            &ca,
            &["127.0.0.1"],
            vec![ExtendedKeyUsagePurpose::ServerAuth],
        );
        let dialer =
            PeerTls::from_pem(ca.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes()).unwrap();
        if let Ok(mut conn) =
            Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &dialer).await
        {
            let _ = conn.send(&vote(1)).await;
        }
        assert!(
            server.await.unwrap().is_err(),
            "a certificate without clientAuth must not be accepted from a dialer"
        );
    }

    #[tokio::test]
    async fn plain_tcp_gets_nothing_through_a_tls_port() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, &["127.0.0.1"])).await;
        let mut plain = Connection::connect(&format!("127.0.0.1:{port}"), None)
            .await
            .unwrap();
        let _ = plain.send(&RpcMessage::Hello(9)).await;
        let _ = plain.send(&vote(1)).await;
        assert!(server.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn a_peer_that_never_finishes_the_handshake_is_dropped_at_the_timeout() {
        let ca = ca("cluster");
        let server =
            peer_tls(&ca, &["127.0.0.1"]).with_handshake_timeout(Duration::from_millis(200));
        let listener = bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            Connection::accept_tls(tcp, &server).await.map(|_| ())
        });
        let mut silent = TcpStream::connect(addr).await.unwrap();
        silent.flush().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the handshake must be abandoned, not wait forever")
            .unwrap();
        assert!(matches!(result, Err(TransportError::HandshakeTimeout)));
    }

    #[test]
    fn settings_that_cannot_be_used_are_errors() {
        let ca = ca("cluster");
        let (cert, key) = node_pem(&ca, &["127.0.0.1"], both());
        let (_, other_key) = node_pem(&ca, &["127.0.0.1"], both());
        let ca_pem = ca.cert.pem();

        let e = PeerTls::from_pem(b"", cert.as_bytes(), key.as_bytes()).unwrap_err();
        assert!(
            e.to_string().contains("CA file holds no certificate"),
            "{e}"
        );
        let e = PeerTls::from_pem(ca_pem.as_bytes(), b"", key.as_bytes()).unwrap_err();
        assert!(e.to_string().contains("holds no certificate"), "{e}");
        let e = PeerTls::from_pem(ca_pem.as_bytes(), cert.as_bytes(), b"").unwrap_err();
        assert!(e.to_string().contains("private key"), "{e}");
        let e = PeerTls::from_pem(ca_pem.as_bytes(), cert.as_bytes(), other_key.as_bytes())
            .unwrap_err();
        assert!(e.to_string().contains("cannot be used together"), "{e}");
        assert!(PeerTls::from_pem(ca_pem.as_bytes(), cert.as_bytes(), key.as_bytes()).is_ok());
    }

    #[test]
    fn errors_never_quote_the_key() {
        let ca = ca("cluster");
        let (cert, _) = node_pem(&ca, &["127.0.0.1"], both());
        let (_, key) = node_pem(&ca, &["127.0.0.1"], both());
        let e = PeerTls::from_pem(ca.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes())
            .unwrap_err()
            .to_string();
        let body: String = key.lines().filter(|l| !l.starts_with("-----")).collect();
        assert!(!e.contains(&body[..20]), "{e}");
        assert!(!format!("{:?}", peer_tls(&ca, &["x"])).contains("PRIVATE"));
    }

    #[test]
    fn a_missing_file_is_named_in_the_error() {
        let e = PeerTls::from_files(
            Path::new("no-such-ca.pem"),
            Path::new("cert.pem"),
            Path::new("key.pem"),
        )
        .unwrap_err();
        assert!(e.to_string().contains("no-such-ca.pem"), "{e}");
    }

    #[test]
    fn the_name_to_verify_is_the_host_part_of_the_peer_address() {
        let name = |a: &str| server_name_of(a).map(|n| n.to_str().into_owned());
        assert_eq!(name("node2:7000").unwrap(), "node2");
        assert_eq!(name("10.0.0.5:7000").unwrap(), "10.0.0.5");
        assert_eq!(name("[::1]:7000").unwrap(), "::1");
        assert_eq!(name("node2.example.com:7000").unwrap(), "node2.example.com");
        assert!(name(":7000").is_err());
        assert!(name("[::1:7000").is_err());
        assert!(name("bad host:7000").is_err());
    }
}
