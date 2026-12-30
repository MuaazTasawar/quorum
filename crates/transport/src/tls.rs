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
//! Each certificate is also tied to ONE node id, by the URI name `urn:quorum:node:<id>` (certgen
//! puts it in every node certificate). The dialing node checks that the node it reached is the
//! one it meant to reach, and the accepting node learns from the certificate, not from the
//! peer's own word, who called: a node holding node 3's certificate cannot pass for node 1.
//!
//! Trust is the cluster CA: any holder of a certificate it signed is a cluster member. Keep that
//! CA for the cluster alone, not shared with anything else.
//!
//! The settings can be replaced while the node runs ([`PeerTls::replace_with`]): every clone of
//! a `PeerTls` shares them, and each handshake uses whatever is current when it starts.
//! [`PeerTls::subscribe`] says when they were replaced, so connections made before can be
//! closed and made again under the new trust.

use crate::tcp::{Connection, TransportError};
use raft_core::NodeId;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// How long a peer gets to finish the TLS handshake before the connection is dropped.
pub const DEFAULT_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The ALPN protocol both ends offer, so a peer connection can never be mistaken for anything
/// else (an HTTPS client that reaches the Raft port by mistake, say).
pub const PEER_ALPN: &[u8] = b"quorum-raft/1";

/// The URI subject alternative name that ties a certificate to a node: `urn:quorum:node:<id>`.
pub const NODE_ID_URI_PREFIX: &str = "urn:quorum:node:";

/// Certificates certgen made before node ids were added carry the id only in their common
/// name, `quorum-node<id>`. They are still accepted, so a cluster need not be re-keyed.
const LEGACY_COMMON_NAME_PREFIX: &str = "quorum-node";

/// The cryptography behind every TLS connection of a node: *ring*, which needs no more to build
/// than a C compiler. rustls marks it as deprecated because it has no post-quantum key exchange,
/// not because of a flaw; its other provider brings a second, larger C library with it.
#[allow(deprecated)]
pub fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// The node id a certificate (DER) is for: its `urn:quorum:node:<id>` name or, failing that, a
/// `quorum-node<id>` common name. The error says, in an operator's words, why there is none.
pub fn node_id_of_certificate(der: &[u8]) -> Result<NodeId, String> {
    use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};
    let (_, cert) =
        X509Certificate::from_der(der).map_err(|e| format!("it cannot be read ({e})"))?;
    let names = cert
        .subject_alternative_name()
        .map_err(|e| format!("its alternative names cannot be read ({e})"))?;
    let mut ids = Vec::new();
    for name in names.iter().flat_map(|n| n.value.general_names.iter()) {
        if let GeneralName::URI(uri) = name {
            if let Some(number) = uri.strip_prefix(NODE_ID_URI_PREFIX) {
                let id = number
                    .parse::<NodeId>()
                    .map_err(|_| format!("its node id name {uri:?} does not hold a node id"))?;
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    ids.dedup();
    match ids.as_slice() {
        [id] => return Ok(*id),
        [] => {}
        _ => return Err(format!("it names more than one node id ({ids:?})")),
    }
    let legacy = cert.subject().iter_common_name().find_map(|cn| {
        cn.as_str()
            .ok()?
            .strip_prefix(LEGACY_COMMON_NAME_PREFIX)?
            .parse::<NodeId>()
            .ok()
    });
    legacy.ok_or_else(|| {
        format!(
            "it names no node id (certgen puts the URI name {NODE_ID_URI_PREFIX}<id> in every \
             node certificate; a certificate made another way needs it too)"
        )
    })
}

/// The moment a certificate stops being valid. Displays as a date, for people.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidUntil {
    /// Seconds since 1970-01-01 UTC.
    pub unix_seconds: i64,
    pub text: String,
}

impl std::fmt::Display for ValidUntil {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

/// When a certificate chain (DER) stops being valid, or why that cannot be read: the earliest
/// end of any certificate in it, because a chain with one expired link is refused whole.
pub fn chain_valid_until<C: AsRef<[u8]>>(chain: &[C]) -> Result<ValidUntil, String> {
    use x509_parser::prelude::{FromDer, X509Certificate};
    let mut earliest: Option<ValidUntil> = None;
    for der in chain {
        let (_, cert) = X509Certificate::from_der(der.as_ref())
            .map_err(|e| format!("it cannot be read ({e})"))?;
        let end = cert.validity().not_after;
        let unix_seconds = end.timestamp();
        if earliest
            .as_ref()
            .is_none_or(|e| unix_seconds < e.unix_seconds)
        {
            earliest = Some(ValidUntil {
                unix_seconds,
                text: end.to_string(),
            });
        }
    }
    earliest.ok_or_else(|| "there is no certificate".to_string())
}

/// The node id of the first certificate a peer presented.
fn peer_node_id(certificates: Option<&[CertificateDer<'_>]>) -> Result<NodeId, TransportError> {
    let first = certificates
        .and_then(|c| c.first())
        .ok_or_else(|| TransportError::CertificateWithoutNodeId("it presented none".into()))?;
    node_id_of_certificate(first).map_err(TransportError::CertificateWithoutNodeId)
}

/// A peer-TLS setting that cannot be used. The message names the file and the problem, and never
/// quotes the file's contents.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct PeerTlsError(String);

fn fail<T>(message: impl Into<String>) -> Result<T, PeerTlsError> {
    Err(PeerTlsError(message.into()))
}

/// The TLS settings of one node for talking to its peers: as a client (dialing) and as a server
/// (accepting), with the same certificate and the same trusted CA. Cheap to clone, and every
/// clone shares the settings: [`replace_with`](Self::replace_with) changes them for all.
#[derive(Clone)]
pub struct PeerTls {
    current: Arc<RwLock<Arc<Settings>>>,
    /// How many times the settings were replaced; subscribers hear of each.
    replaced: Arc<tokio::sync::watch::Sender<u64>>,
    handshake_timeout: Duration,
}

/// One complete set: what a handshake uses from start to finish.
struct Settings {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
    /// The node id this node's own certificate is for, or why it has none.
    node_id: Result<NodeId, String>,
    /// When this node's own certificate chain stops being valid, or why that cannot be read.
    valid_until: Result<ValidUntil, String>,
}

impl std::fmt::Debug for PeerTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerTls")
            .field("handshake_timeout", &self.handshake_timeout)
            .field("node_id", &self.settings().node_id)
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
        let node_id = node_id_of_certificate(&certs[0]);
        let valid_until = chain_valid_until(&certs);
        let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| {
            PeerTlsError(format!("cannot read a private key from the key file: {e}"))
        })?;

        let provider = crypto_provider();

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
            current: Arc::new(RwLock::new(Arc::new(Settings {
                client: Arc::new(client),
                server: Arc::new(server),
                node_id,
                valid_until,
            }))),
            replaced: Arc::new(tokio::sync::watch::channel(0).0),
            handshake_timeout: DEFAULT_PEER_HANDSHAKE_TIMEOUT,
        })
    }

    fn settings(&self) -> Arc<Settings> {
        // A panic while the lock was held cannot leave the slot half written: it only ever
        // holds a complete set.
        self.current
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Makes `newer`'s certificate, key and CA the ones this `PeerTls`, and every clone of it,
    /// uses for the handshakes that start from now on. The handshake timeout stays.
    pub fn replace_with(&self, newer: &PeerTls) {
        let settings = newer.settings();
        *self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = settings;
        self.replaced.send_modify(|count| *count += 1);
    }

    /// Hears of every later [`replace_with`](Self::replace_with) on this `PeerTls` or any clone
    /// of it: `changed()` returns once the settings were replaced.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.replaced.subscribe()
    }

    /// The node id this node's own certificate is for, or why it is not tied to one.
    pub fn node_id(&self) -> Result<NodeId, String> {
        self.settings().node_id.clone()
    }

    /// When this node's own certificate chain stops being valid, or why that cannot be read.
    pub fn valid_until(&self) -> Result<ValidUntil, String> {
        self.settings().valid_until.clone()
    }

    /// Checks that this node's own certificate is node `id`'s. A node started with another
    /// node's certificate would be refused by every peer; this says so at startup instead.
    pub fn check_node_id(&self, id: NodeId) -> Result<(), PeerTlsError> {
        match &self.settings().node_id {
            Ok(found) if *found == id => Ok(()),
            Ok(found) => fail(format!(
                "the peer certificate is node {found}'s, but this is node {id} (QUORUM_NODE_ID): \
                 give each node its own certificate"
            )),
            Err(why) => fail(format!(
                "the peer certificate cannot be tied to node {id}: {why}"
            )),
        }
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
    let io = match error {
        TransportError::Io(io) => io,
        TransportError::CertificateNodeId { expected, found } => {
            return Some(format!(
                "its certificate is node {found}'s, not node {expected}'s: QUORUM_PEERS gives the \
                 wrong address for node {expected}, or that node was given another node's \
                 certificate"
            ))
        }
        TransportError::CertificateWithoutNodeId(why) => {
            return Some(format!("its certificate is not tied to a node: {why}"))
        }
        _ => return None,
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
    /// certificate from the cluster CA valid for the host in `addr` and, when `peer_id` is
    /// given, for that node id. It is shown ours.
    pub async fn connect_tls(
        addr: &str,
        peer_id: Option<NodeId>,
        tls: &PeerTls,
    ) -> Result<Self, TransportError> {
        let name = server_name_of(addr)?;
        let tcp = crate::tcp::dial(addr).await?;
        let connector = TlsConnector::from(tls.settings().client.clone());
        let stream = tokio::time::timeout(tls.handshake_timeout, connector.connect(name, tcp))
            .await
            .map_err(|_| TransportError::HandshakeTimeout)??;
        let found = peer_node_id(stream.get_ref().1.peer_certificates())?;
        if let Some(expected) = peer_id {
            if found != expected {
                return Err(TransportError::CertificateNodeId { expected, found });
            }
        }
        Ok(Self::over(stream, peer_id).certified(found))
    }

    /// Completes the server side of a mutual-TLS handshake on an accepted socket. A peer that
    /// presents no certificate, one the cluster CA did not sign, or one not tied to a node id is
    /// refused here. The connection then knows, from the certificate, which node called
    /// ([`Connection::certified_node_id`]).
    pub async fn accept_tls(stream: TcpStream, tls: &PeerTls) -> Result<Self, TransportError> {
        crate::tcp::prepare(&stream)?;
        let acceptor = TlsAcceptor::from(tls.settings().server.clone());
        let stream = tokio::time::timeout(tls.handshake_timeout, acceptor.accept(stream))
            .await
            .map_err(|_| TransportError::HandshakeTimeout)??;
        let found = peer_node_id(stream.get_ref().1.peer_certificates())?;
        Ok(Self::over(stream, None).certified(found))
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

    /// A node certificate (server + client) for node `id` (none if `None`) and `names`, signed by
    /// `ca`.
    fn node_pem(
        ca: &Ca,
        id: Option<NodeId>,
        names: &[&str],
        usages: Vec<ExtendedKeyUsagePurpose>,
    ) -> (String, String) {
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
        if let Some(id) = id {
            params.subject_alt_names.push(SanType::URI(
                format!("{NODE_ID_URI_PREFIX}{id}").try_into().unwrap(),
            ));
        }
        params.extended_key_usages = usages;
        let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    fn der_of(pem: &str) -> Vec<u8> {
        CertificateDer::from_pem_slice(pem.as_bytes())
            .unwrap()
            .to_vec()
    }

    fn both() -> Vec<ExtendedKeyUsagePurpose> {
        vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ]
    }

    fn peer_tls(ca: &Ca, id: NodeId, names: &[&str]) -> PeerTls {
        let (cert, key) = node_pem(ca, Some(id), names, both());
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

    /// Accepts connections with `server` TLS for as long as the test runs, and answers each
    /// message it receives with the same message.
    async fn serve_many(server: PeerTls) -> String {
        let listener = bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let server = server.clone();
                tokio::spawn(async move {
                    let Ok(mut conn) = Connection::accept_tls(tcp, &server).await else {
                        return;
                    };
                    while let Ok(msg) = conn.recv().await {
                        if conn.send(&msg).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        format!("127.0.0.1:{port}")
    }

    #[tokio::test]
    async fn replaced_settings_are_used_from_the_next_handshake_on() {
        let (old_ca, new_ca) = (ca("old"), ca("new"));
        let server = peer_tls(&old_ca, 2, &["127.0.0.1"]);
        let addr = serve_many(server.clone()).await;
        let old_client = peer_tls(&old_ca, 1, &["127.0.0.1"]);
        let new_client = peer_tls(&new_ca, 1, &["127.0.0.1"]);

        let mut open = Connection::connect_tls(&addr, Some(2), &old_client)
            .await
            .unwrap();
        assert!(Connection::connect_tls(&addr, Some(2), &new_client)
            .await
            .is_err());

        // The node is given a certificate from the new CA, and trusts only that CA now.
        let replacement = peer_tls(&new_ca, 2, &["127.0.0.1"]);
        let until = replacement.valid_until().unwrap();
        let told = server.clone().subscribe();
        assert!(!told.has_changed().unwrap());
        server.replace_with(&replacement);
        assert!(
            told.has_changed().unwrap(),
            "every clone's subscribers hear of it"
        );
        // Replacing one PeerTls does not touch an unrelated one.
        assert!(!old_client.subscribe().has_changed().unwrap());
        assert_eq!(server.valid_until().unwrap(), until);

        let mut fresh = Connection::connect_tls(&addr, Some(2), &new_client)
            .await
            .expect("the new certificate is the one presented now");
        fresh.send(&vote(1)).await.unwrap();
        assert!(matches!(
            fresh.recv().await.unwrap(),
            RpcMessage::RequestVote(_)
        ));
        assert!(
            Connection::connect_tls(&addr, Some(2), &old_client)
                .await
                .is_err(),
            "and the old CA is no longer trusted"
        );

        // The connection made before carries on.
        open.send(&vote(2)).await.unwrap();
        assert!(matches!(open.recv().await.unwrap(), RpcMessage::RequestVote(r) if r.term == 2));
    }

    #[test]
    fn a_certificate_says_until_when_it_is_valid() {
        let ca = ca("cluster");
        let tls = peer_tls(&ca, 1, &["127.0.0.1"]);
        let until = tls.valid_until().unwrap();
        // rcgen's default end of validity.
        assert!(until.to_string().contains("4096"), "{until}");
        assert!(chain_valid_until(&[b"not a certificate"]).is_err());
        assert!(chain_valid_until::<&[u8]>(&[]).is_err());
    }

    #[test]
    fn a_chain_is_valid_only_until_its_first_certificate_to_expire() {
        let ending = |year| {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.not_after = rcgen::date_time_ymd(year, 1, 1);
            params.self_signed(&key).unwrap().der().to_vec()
        };
        let (first, second) = (ending(2040), ending(2050));
        for chain in [
            vec![first.clone(), second.clone()],
            vec![second.clone(), first],
        ] {
            let until = chain_valid_until(&chain).unwrap();
            assert_eq!(until.unix_seconds, 2_208_988_800, "{until}");
            assert!(until.to_string().contains("2040"), "{until}");
        }
        // From 2050 on, certificates write their dates in another format.
        assert_eq!(
            chain_valid_until(&[second]).unwrap().unix_seconds,
            2_524_608_000
        );
    }

    #[tokio::test]
    async fn two_nodes_of_one_cluster_talk_over_mutual_tls() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, 2, &["localhost", "127.0.0.1"])).await;
        let client = peer_tls(&ca, 1, &["localhost", "127.0.0.1"]);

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
        let (port, server) = serve_one(peer_tls(&ca, 2, &["localhost"])).await;
        let client = peer_tls(&ca, 1, &["localhost"]);
        let mut conn = Connection::connect_tls(&format!("localhost:{port}"), None, &client)
            .await
            .unwrap();
        conn.send(&vote(1)).await.unwrap();
        assert!(server.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn a_dialer_without_a_certificate_is_refused_before_any_message_is_read() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, 2, &["127.0.0.1"])).await;

        // A client that trusts the cluster CA but has no certificate of its own.
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(ca.cert.pem().as_bytes()).unwrap())
            .unwrap();
        let provider = crypto_provider();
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
        let (port, server) = serve_one(peer_tls(&ours, 2, &["127.0.0.1"])).await;
        // The intruder trusts our CA (it can verify us) but its own certificate is from its CA.
        let (cert, key) = node_pem(&theirs, Some(1), &["127.0.0.1"], both());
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
        let (port, _server) = serve_one(peer_tls(&theirs, 2, &["127.0.0.1"])).await;
        let client = peer_tls(&ours, 1, &["127.0.0.1"]);
        let result = Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &client).await;
        assert!(result.is_err(), "an impostor node must not be talked to");
    }

    #[tokio::test]
    async fn a_certificate_from_another_ca_is_explained_on_both_sides() {
        // Same name as ours, as two certgen CAs are: the check then fails on the signature.
        for theirs_name in ["impostor", "cluster"] {
            let ours = ca("cluster");
            let theirs = ca(theirs_name);
            let (port, server) = serve_one(peer_tls(&theirs, 2, &["127.0.0.1"])).await;
            let client = peer_tls(&ours, 1, &["127.0.0.1"]);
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
        let (port, _server) = serve_one(peer_tls(&ca, 2, &["node7.internal"])).await;
        let client = peer_tls(&ca, 1, &["127.0.0.1"]);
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
        let client = peer_tls(&ca, 1, &["127.0.0.1"]);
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
        let (port, _server) = serve_one(peer_tls(&ca, 2, &["node7.internal"])).await;
        let client = peer_tls(&ca, 1, &["127.0.0.1"]);
        let result = Connection::connect_tls(&format!("127.0.0.1:{port}"), None, &client).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn a_server_only_certificate_cannot_be_used_to_dial() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, 2, &["127.0.0.1"])).await;
        let (cert, key) = node_pem(
            &ca,
            Some(1),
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
        let (port, server) = serve_one(peer_tls(&ca, 2, &["127.0.0.1"])).await;
        let mut plain = Connection::connect(&format!("127.0.0.1:{port}"), None)
            .await
            .unwrap();
        let _ = plain
            .send(&RpcMessage::Hello {
                node_id: 9,
                supports: 0,
                allows: 0,
            })
            .await;
        let _ = plain.send(&vote(1)).await;
        assert!(server.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn a_peer_that_never_finishes_the_handshake_is_dropped_at_the_timeout() {
        let ca = ca("cluster");
        let server =
            peer_tls(&ca, 1, &["127.0.0.1"]).with_handshake_timeout(Duration::from_millis(200));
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
        let (cert, key) = node_pem(&ca, Some(1), &["127.0.0.1"], both());
        let (_, other_key) = node_pem(&ca, Some(1), &["127.0.0.1"], both());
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
        let (cert, _) = node_pem(&ca, Some(1), &["127.0.0.1"], both());
        let (_, key) = node_pem(&ca, Some(1), &["127.0.0.1"], both());
        let e = PeerTls::from_pem(ca.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes())
            .unwrap_err()
            .to_string();
        let body: String = key.lines().filter(|l| !l.starts_with("-----")).collect();
        assert!(!e.contains(&body[..20]), "{e}");
        assert!(!format!("{:?}", peer_tls(&ca, 1, &["x"])).contains("PRIVATE"));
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

    // ---- node ids -------------------------------------------------------------

    #[test]
    fn a_certificate_names_its_node_by_uri_or_by_the_old_common_name() {
        let ca = ca("cluster");
        let (tagged, _) = node_pem(&ca, Some(4), &["127.0.0.1"], both());
        assert_eq!(node_id_of_certificate(&der_of(&tagged)), Ok(4));

        // certgen before node ids: only the common name says which node.
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["node5".to_string()]).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, "quorum-node5");
        let legacy = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
        assert_eq!(node_id_of_certificate(legacy.der()), Ok(5));

        let (untagged, _) = node_pem(&ca, None, &["127.0.0.1"], both());
        let why = node_id_of_certificate(&der_of(&untagged)).unwrap_err();
        assert!(why.contains("names no node id"), "{why}");
        assert!(why.contains("urn:quorum:node:"), "{why}");
    }

    #[test]
    fn a_certificate_with_two_node_ids_or_a_bad_one_is_tied_to_none() {
        let ca = ca("cluster");
        let with_uris = |uris: &[&str]| {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(vec!["node1".to_string()]).unwrap();
            for uri in uris {
                params
                    .subject_alt_names
                    .push(SanType::URI(uri.to_string().try_into().unwrap()));
            }
            params.signed_by(&key, &ca.cert, &ca.key).unwrap()
        };
        let two = with_uris(&["urn:quorum:node:1", "urn:quorum:node:2"]);
        assert!(node_id_of_certificate(two.der())
            .unwrap_err()
            .contains("more than one"));
        let same_twice = with_uris(&["urn:quorum:node:3", "urn:quorum:node:3"]);
        assert_eq!(node_id_of_certificate(same_twice.der()), Ok(3));
        let bad = with_uris(&["urn:quorum:node:x"]);
        assert!(node_id_of_certificate(bad.der())
            .unwrap_err()
            .contains("does not hold a node id"));
        // Other URIs are none of our business.
        let other = with_uris(&["https://example.com/", "urn:quorum:node:6"]);
        assert_eq!(node_id_of_certificate(other.der()), Ok(6));
        assert!(node_id_of_certificate(b"not a certificate").is_err());
    }

    #[test]
    fn a_node_knows_which_node_its_own_certificate_is_for() {
        let ca = ca("cluster");
        let tls = peer_tls(&ca, 3, &["127.0.0.1"]);
        assert_eq!(tls.node_id(), Ok(3));
        assert!(tls.check_node_id(3).is_ok());
        let e = tls.check_node_id(2).unwrap_err().to_string();
        assert!(e.contains("node 3's, but this is node 2"), "{e}");

        let (cert, key) = node_pem(&ca, None, &["127.0.0.1"], both());
        let untagged =
            PeerTls::from_pem(ca.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes()).unwrap();
        let e = untagged.check_node_id(1).unwrap_err().to_string();
        assert!(e.contains("cannot be tied to node 1"), "{e}");
    }

    #[tokio::test]
    async fn both_ends_learn_the_other_nodes_id_from_its_certificate() {
        let ca = ca("cluster");
        let server = peer_tls(&ca, 2, &["127.0.0.1"]);
        let listener = bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let conn = Connection::accept_tls(tcp, &server).await.unwrap();
            conn.certified_node_id()
        });
        let client = peer_tls(&ca, 1, &["127.0.0.1"]);
        let conn = Connection::connect_tls(&format!("127.0.0.1:{port}"), Some(2), &client)
            .await
            .unwrap();
        assert_eq!(conn.certified_node_id(), Some(2));
        assert_eq!(task.await.unwrap(), Some(1));
    }

    #[tokio::test]
    async fn a_dialer_refuses_a_node_holding_another_nodes_certificate() {
        // Node 3 answers on the address the dialer has for node 2 (a wrong QUORUM_PEERS, or a
        // node that took over another's address).
        let ca = ca("cluster");
        let (port, _server) = serve_one(peer_tls(&ca, 3, &["127.0.0.1"])).await;
        let client = peer_tls(&ca, 1, &["127.0.0.1"]);
        let error = Connection::connect_tls(&format!("127.0.0.1:{port}"), Some(2), &client)
            .await
            .err()
            .unwrap();
        assert!(
            matches!(
                error,
                TransportError::CertificateNodeId {
                    expected: 2,
                    found: 3
                }
            ),
            "{error:?}"
        );
        let problem = certificate_problem(&error).unwrap();
        assert!(problem.contains("node 3's, not node 2's"), "{problem}");
    }

    #[tokio::test]
    async fn a_dialer_whose_certificate_names_no_node_is_refused() {
        let ca = ca("cluster");
        let (port, server) = serve_one(peer_tls(&ca, 2, &["127.0.0.1"])).await;
        let (cert, key) = node_pem(&ca, None, &["127.0.0.1"], both());
        let anonymous =
            PeerTls::from_pem(ca.cert.pem().as_bytes(), cert.as_bytes(), key.as_bytes()).unwrap();
        if let Ok(mut conn) =
            Connection::connect_tls(&format!("127.0.0.1:{port}"), Some(2), &anonymous).await
        {
            let _ = conn.send(&vote(1)).await;
        }
        let error = server.await.unwrap().unwrap_err();
        assert!(
            matches!(error, TransportError::CertificateWithoutNodeId(_)),
            "{error:?}"
        );
        assert!(certificate_problem(&error)
            .unwrap()
            .contains("not tied to a node"));
    }

    #[tokio::test]
    async fn plain_tcp_connections_prove_no_node_id() {
        let listener = bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepted = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            Connection::from_stream(tcp, None)
                .unwrap()
                .certified_node_id()
        });
        let conn = Connection::connect(&addr, Some(2)).await.unwrap();
        assert_eq!(conn.certified_node_id(), None);
        assert_eq!(accepted.await.unwrap(), None);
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
