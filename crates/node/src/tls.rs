//! TLS for the HTTP API.
//!
//! With `QUORUM_TLS_CERT_FILE` and `QUORUM_TLS_KEY_FILE` set, the node serves its HTTP API (keys,
//! admin, health, metrics, the dashboard and the WebSocket stream) over HTTPS instead of HTTP,
//! so a bearer token and the data no longer cross the network in clear text.
//!
//! * TLS 1.2 and 1.3, with rustls' default (modern) cipher suites, on the `ring` crypto backend.
//! * HTTP/1.1 only (ALPN `http/1.1`). The WebSocket stream needs it, and the API gains nothing
//!   from HTTP/2.
//! * The certificate chain and the private key are PEM files read at startup. A file that is
//!   missing, unreadable, empty or not PEM, or a key that does not belong to the certificate,
//!   stops the node: it never falls back to plain HTTP when TLS was asked for.
//! * The files are read again when they change ([`crate::tls_reload`]): new connections get the
//!   new certificate, connections already open keep theirs. A replacement that cannot be used is
//!   refused and the certificate in use stays.
//! * The certificate must be valid for the name or address clients use. Clients verify it; this
//!   node does not authenticate its clients (that is what the API tokens are for).
//!
//! Handshakes happen off the accept path: a client that connects and then says nothing cannot
//! hold up anyone else, at most [`MAX_PENDING_HANDSHAKES`] are in progress at once (further
//! connections are dropped), and each is abandoned after the handshake timeout.

use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Semaphore};
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;

/// How long a client gets to finish the TLS handshake.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// The most handshakes in progress at once. A flood beyond this is dropped, not queued.
pub const MAX_PENDING_HANDSHAKES: usize = 256;

/// Reads the certificate chain and private key and builds the server's TLS settings.
///
/// `cert_path` holds the server certificate first, then any intermediates (the usual
/// "fullchain" PEM); `key_path` holds its private key (PKCS#8, PKCS#1 or SEC1).
pub fn load_server_config(cert_path: &Path, key_path: &Path) -> anyhow::Result<Arc<ServerConfig>> {
    let certs = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| {
            anyhow::anyhow!(
                "cannot read the certificate file {}: {e}",
                cert_path.display()
            )
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            anyhow::anyhow!(
                "the certificate file {} is not valid PEM: {e}",
                cert_path.display()
            )
        })?;
    if certs.is_empty() {
        anyhow::bail!(
            "the certificate file {} holds no certificate",
            cert_path.display()
        );
    }
    warn_if_readable_by_others(key_path);
    // Errors here describe the problem without quoting any of the file.
    let key = PrivateKeyDer::from_pem_file(key_path).map_err(|e| {
        anyhow::anyhow!("cannot read a private key from {}: {e}", key_path.display())
    })?;

    let provider = transport::tls::crypto_provider();
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| anyhow::anyhow!("TLS protocol versions: {e}"))?
        .with_no_client_auth()
        // Also checks that the key belongs to the certificate.
        .with_single_cert(certs, key)
        .map_err(|e| {
            anyhow::anyhow!(
                "the certificate {} and the key {} cannot be used together: {e}",
                cert_path.display(),
                key_path.display()
            )
        })?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// The HTTP API's TLS settings, replaceable while the node runs: every clone shares them, and
/// each connection uses those current when it is accepted.
#[derive(Clone)]
pub struct ServerTls(Arc<RwLock<Arc<ServerConfig>>>);

impl ServerTls {
    pub fn new(config: Arc<ServerConfig>) -> Self {
        Self(Arc::new(RwLock::new(config)))
    }

    /// The settings new connections get.
    pub fn current(&self) -> Arc<ServerConfig> {
        // The slot only ever holds a complete config, so a poisoned lock is still usable.
        self.0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Makes `config` the settings for connections accepted from now on.
    pub fn replace(&self, config: Arc<ServerConfig>) {
        *self
            .0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = config;
    }
}

impl From<Arc<ServerConfig>> for ServerTls {
    fn from(config: Arc<ServerConfig>) -> Self {
        Self::new(config)
    }
}

/// When the certificate chain in a PEM file stops being valid: the earliest end in it.
pub fn pem_file_valid_until(cert_path: &Path) -> Result<transport::ValidUntil, String> {
    let chain = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("cannot read {}: {e}", cert_path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{} is not valid PEM: {e}", cert_path.display()))?;
    transport::chain_valid_until(&chain).map_err(|e| format!("{}: {e}", cert_path.display()))
}

/// A private key that other users can read is a leaked key. Only checked where permission bits
/// mean something; a warning, because the node's owner may know better.
fn warn_if_readable_by_others(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            if meta.permissions().mode() & 0o077 != 0 {
                tracing::warn!(
                    path = %path.display(),
                    "the TLS private key can be read by other users; restrict it (chmod 600)"
                );
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// Accepts TCP connections and hands over only those that complete a TLS handshake, for
/// `axum::serve`.
pub struct TlsListener {
    ready: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    local_addr: SocketAddr,
}

impl TlsListener {
    /// Starts accepting on `listener`. The accepting task ends when this value is dropped. Each
    /// connection gets the settings `tls` holds when it is accepted.
    pub fn new(
        listener: TcpListener,
        tls: impl Into<ServerTls>,
        handshake_timeout: Duration,
    ) -> io::Result<Self> {
        let local_addr = listener.local_addr()?;
        let (tx, ready) = mpsc::channel(64);
        tokio::spawn(accept_loop(listener, tls.into(), handshake_timeout, tx));
        Ok(Self { ready, local_addr })
    }
}

async fn accept_loop(
    listener: TcpListener,
    tls: ServerTls,
    handshake_timeout: Duration,
    ready: mpsc::Sender<(TlsStream<TcpStream>, SocketAddr)>,
) {
    let slots = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));
    loop {
        let (tcp, peer) = tokio::select! {
            // The server has gone away.
            _ = ready.closed() => return,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    // Typically out of file descriptors: back off instead of spinning.
                    tracing::warn!(error = %e, "accepting a connection failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            tracing::debug!(%peer, "too many TLS handshakes in progress; dropping the connection");
            continue;
        };
        crate::connections::prepare(&tcp);
        let acceptor = TlsAcceptor::from(tls.current());
        let ready = ready.clone();
        tokio::spawn(async move {
            let _slot = slot;
            match tokio::time::timeout(handshake_timeout, acceptor.accept(tcp)).await {
                Ok(Ok(stream)) => {
                    let _ = ready.send((stream, peer)).await;
                }
                // Scanners and plain-HTTP clients land here; it is not worth a warning.
                Ok(Err(e)) => tracing::debug!(%peer, error = %e, "TLS handshake failed"),
                Err(_) => tracing::debug!(%peer, "TLS handshake timed out"),
            }
        });
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.ready.recv().await {
            Some(connection) => connection,
            // The accepting task ended: there is nothing more to serve.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
        KeyUsagePurpose, SanType,
    };
    use std::path::PathBuf;

    struct Pki {
        ca_pem: String,
        cert_pem: String,
        key_pem: String,
    }

    fn pki(name: &str) -> Pki {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.distinguished_name.push(DnType::CommonName, name);
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        let leaf_key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        leaf.subject_alt_names
            .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
        leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let leaf_cert = leaf.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();
        Pki {
            ca_pem: ca_cert.pem(),
            cert_pem: leaf_cert.pem(),
            key_pem: leaf_key.serialize_pem(),
        }
    }

    fn dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("quorum-tls-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write(dir: &Path, name: &str, text: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, text).unwrap();
        path
    }

    fn error_of(cert: &Path, key: &Path) -> String {
        load_server_config(cert, key).err().unwrap().to_string()
    }

    #[test]
    fn a_certificate_and_its_key_load_and_the_server_speaks_http_1_1_only() {
        let d = dir("ok");
        let p = pki("Quorum test CA");
        let cert = write(&d, "cert.pem", &p.cert_pem);
        let key = write(&d, "key.pem", &p.key_pem);
        let config = load_server_config(&cert, &key).unwrap();
        assert_eq!(config.alpn_protocols, vec![b"http/1.1".to_vec()]);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_fullchain_file_with_the_ca_after_the_certificate_loads() {
        let d = dir("chain");
        let p = pki("Quorum test CA");
        let cert = write(&d, "chain.pem", &format!("{}{}", p.cert_pem, p.ca_pem));
        let key = write(&d, "key.pem", &p.key_pem);
        assert!(load_server_config(&cert, &key).is_ok());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn missing_or_unusable_files_are_refused_and_named() {
        let d = dir("bad");
        let p = pki("Quorum test CA");
        let cert = write(&d, "cert.pem", &p.cert_pem);
        let key = write(&d, "key.pem", &p.key_pem);
        let nowhere = d.join("nowhere.pem");

        let e = error_of(&nowhere, &key);
        assert!(
            e.contains("nowhere.pem") && e.contains("certificate"),
            "{e}"
        );
        let e = error_of(&cert, &nowhere);
        assert!(
            e.contains("nowhere.pem") && e.contains("private key"),
            "{e}"
        );

        // Not PEM at all, and PEM that holds no certificate.
        let garbage = write(&d, "garbage.pem", "this is not a certificate\n");
        assert!(error_of(&garbage, &key).contains("holds no certificate"));
        let empty = write(&d, "empty.pem", "");
        assert!(error_of(&empty, &key).contains("holds no certificate"));
        // A certificate file given where the key should be, and the reverse.
        assert!(error_of(&cert, &cert).contains("private key"));
        assert!(load_server_config(&key, &key).is_err());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_key_that_does_not_belong_to_the_certificate_is_refused() {
        let d = dir("mismatch");
        let a = pki("CA one");
        let b = pki("CA two");
        let cert = write(&d, "cert.pem", &a.cert_pem);
        let key = write(&d, "key.pem", &b.key_pem);
        let e = error_of(&cert, &key);
        assert!(e.contains("cannot be used together"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn an_error_never_quotes_the_private_key() {
        let d = dir("quote");
        let a = pki("CA one");
        let b = pki("CA two");
        let cert = write(&d, "cert.pem", &a.cert_pem);
        let key = write(&d, "key.pem", &b.key_pem);
        let body: String = b
            .key_pem
            .lines()
            .filter(|l| !l.starts_with("-----"))
            .collect();
        let e = error_of(&cert, &key);
        assert!(!e.contains(&body[..40]), "{e}");
        // Even when the "key" file is really a certificate.
        let e = error_of(&cert, &cert);
        assert!(!e.contains(&body[..40]), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn every_connection_is_prepared() {
        let pki = pki("prepared");
        let dir = dir("prepared");
        let cert = write(&dir, "cert.pem", &pki.cert_pem);
        let key = write(&dir, "key.pem", &pki.key_pem);
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = tcp.local_addr().unwrap();
        let config = load_server_config(&cert, &key).unwrap();
        let mut listener = TlsListener::new(tcp, config, DEFAULT_HANDSHAKE_TIMEOUT).unwrap();

        let mut roots = rustls::RootCertStore::empty();
        let ca = CertificateDer::from_pem_slice(pki.ca_pem.as_bytes()).unwrap();
        roots.add(ca).unwrap();
        let provider = transport::tls::crypto_provider();
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let tcp = TcpStream::connect(address).await.unwrap();
        let client = connector.connect("localhost".try_into().unwrap(), tcp);
        let _client = tokio::spawn(client);
        let (stream, _) = axum::serve::Listener::accept(&mut listener).await;
        crate::connections::assert_prepared(stream.get_ref().0);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
