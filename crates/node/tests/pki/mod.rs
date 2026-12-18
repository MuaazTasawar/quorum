//! A throwaway certificate authority and a server certificate for tests. The server certificate
//! is valid for `localhost` and `127.0.0.1`, which is how the tests reach the nodes.
#![allow(dead_code)]

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use rustls::pki_types::{pem::PemObject, CertificateDer};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_rustls::TlsConnector;

pub struct Pki {
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
}

/// A new CA (named `ca_name`) and a server certificate signed by it.
pub fn generate(ca_name: &str) -> Pki {
    generate_until(ca_name, 4096)
}

/// [`generate`], with a server certificate that expires when `year` begins.
pub fn generate_until(ca_name: &str, year: i32) -> Pki {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.distinguished_name.push(DnType::CommonName, ca_name);
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca.self_signed(&ca_key).unwrap();

    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    leaf.subject_alt_names
        .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
    leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    leaf.not_after = rcgen::date_time_ymd(year, 1, 1);
    let leaf_cert = leaf.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();

    Pki {
        ca_pem: ca_cert.pem(),
        cert_pem: leaf_cert.pem(),
        key_pem: leaf_key.serialize_pem(),
    }
}

impl Pki {
    /// Writes `cert.pem`, `key.pem` and `ca.pem` into `dir` and returns the three paths.
    pub fn write(&self, dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
        std::fs::create_dir_all(dir).unwrap();
        let (cert, key, ca) = (
            dir.join("cert.pem"),
            dir.join("key.pem"),
            dir.join("ca.pem"),
        );
        std::fs::write(&cert, &self.cert_pem).unwrap();
        std::fs::write(&key, &self.key_pem).unwrap();
        std::fs::write(&ca, &self.ca_pem).unwrap();
        (cert, key, ca)
    }

    /// The server's TLS settings, loaded through the node's own loader.
    pub fn server_config(&self, tag: &str) -> Arc<rustls::ServerConfig> {
        // Unique per call, not just per process: tests in one binary run in parallel, and
        // two of them writing the same folder at once load each other's key and certificate.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("quorum-pki-{tag}-{}-{n}", std::process::id()));
        let (cert, key, _) = self.write(&dir);
        let config = node::tls::load_server_config(&cert, &key).expect("test certificate loads");
        let _ = std::fs::remove_dir_all(&dir);
        config
    }

    /// Client settings that trust `ca_pem` and nothing else.
    pub fn client_config(ca_pem: &str) -> Arc<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            roots.add(cert.unwrap()).unwrap();
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        Arc::new(
            rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
    }

    /// A client that trusts this PKI's CA.
    pub fn connector(&self) -> TlsConnector {
        TlsConnector::from(Self::client_config(&self.ca_pem))
    }
}

/// A cluster CA that issues node certificates for peer (mutual) TLS.
pub struct PeerCa {
    pub ca_pem: String,
    cert: rcgen::Certificate,
    key: KeyPair,
}

impl PeerCa {
    pub fn new(name: &str) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.distinguished_name.push(DnType::CommonName, name);
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let cert = ca.self_signed(&key).unwrap();
        Self {
            ca_pem: cert.pem(),
            cert,
            key,
        }
    }

    /// A node certificate (server AND client use) for node `id` (no node id if `None`),
    /// `localhost` and `127.0.0.1`. Returns the certificate and key PEM.
    pub fn node(&self, id: Option<u32>) -> (String, String) {
        self.node_until(id, 4096)
    }

    /// [`node`](Self::node), with a certificate that expires when `year` begins.
    pub fn node_until(&self, id: Option<u32>, year: i32) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        params
            .subject_alt_names
            .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
        if let Some(id) = id {
            params.subject_alt_names.push(SanType::URI(
                format!("urn:quorum:node:{id}").try_into().unwrap(),
            ));
        }
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params.not_after = rcgen::date_time_ymd(year, 1, 1);
        let cert = params.signed_by(&key, &self.cert, &self.key).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    /// Writes `peer-ca.pem`, `peer-cert.pem` and `peer-key.pem` for a new certificate for node
    /// `id` into `dir`; returns the three paths in that order.
    pub fn write_node(&self, dir: &Path, id: Option<u32>) -> (PathBuf, PathBuf, PathBuf) {
        std::fs::create_dir_all(dir).unwrap();
        let (cert_pem, key_pem) = self.node(id);
        let paths = (
            dir.join("peer-ca.pem"),
            dir.join("peer-cert.pem"),
            dir.join("peer-key.pem"),
        );
        std::fs::write(&paths.0, &self.ca_pem).unwrap();
        std::fs::write(&paths.1, cert_pem).unwrap();
        std::fs::write(&paths.2, key_pem).unwrap();
        paths
    }
}
