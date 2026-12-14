//! `certgen`: makes the certificates a Quorum cluster needs for TLS.
//!
//! * `certgen ca` makes a cluster CA (`ca.pem` + `ca.key`).
//! * `certgen node --id N` makes a certificate for node N signed by that CA (`nodeN.pem` +
//!   `nodeN.key`). It is valid for `nodeN`, `localhost`, `127.0.0.1` and any `--dns` / `--ip`
//!   you add, and carries both the `serverAuth` and `clientAuth` usages, so the same files
//!   work for the HTTPS API (`QUORUM_TLS_*`) and for peer mutual TLS (`QUORUM_PEER_TLS_*`).
//! * `certgen cluster --nodes N` does both: a new CA and certificates for nodes 1..=N.
//!
//! Keys are ECDSA P-256. Existing files are never overwritten without `--force`, so a CA key
//! cannot be replaced by accident (that would silently invalidate every node certificate).

use anyhow::{bail, Context};
use clap::{Args, Parser, Subcommand};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, SanType,
};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use time::{Duration, OffsetDateTime};

const DEFAULT_CA_NAME: &str = "Quorum cluster CA";
const DEFAULT_CA_DAYS: u32 = 3650;
const DEFAULT_NODE_DAYS: u32 = 825;
/// Longest validity accepted, so a typo cannot make a certificate that outlives everything.
const MAX_DAYS: u32 = 36500;

#[derive(Parser, Debug)]
#[command(
    name = "certgen",
    about = "Makes a cluster CA and node certificates for Quorum (HTTPS API and peer mutual TLS)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Make a new cluster CA: ca.pem (share with every node and client) and ca.key (keep safe).
    Ca {
        /// Directory to write into (created if missing).
        #[arg(long, default_value = "certs")]
        out: PathBuf,
        /// The CA's common name.
        #[arg(long, default_value = DEFAULT_CA_NAME)]
        name: String,
        /// Days the CA certificate is valid.
        #[arg(long, default_value_t = DEFAULT_CA_DAYS)]
        days: u32,
        /// Replace ca.pem / ca.key if they exist (invalidates every certificate the old CA signed).
        #[arg(long)]
        force: bool,
    },
    /// Make a certificate for one node, signed by an existing CA.
    Node {
        /// The node's id (QUORUM_NODE_ID); names the files nodeN.pem / nodeN.key.
        #[arg(long)]
        id: u32,
        /// Directory holding ca.pem and ca.key.
        #[arg(long, default_value = "certs")]
        ca_dir: PathBuf,
        /// Directory to write into (defaults to --ca-dir).
        #[arg(long)]
        out: Option<PathBuf>,
        #[command(flatten)]
        names: NameArgs,
        /// Days the node certificate is valid.
        #[arg(long, default_value_t = DEFAULT_NODE_DAYS)]
        days: u32,
        /// Replace nodeN.pem / nodeN.key if they exist.
        #[arg(long)]
        force: bool,
    },
    /// Make a new CA and certificates for nodes 1..=N in one go.
    Cluster {
        /// How many nodes.
        #[arg(long)]
        nodes: u32,
        /// Directory to write into (created if missing).
        #[arg(long, default_value = "certs")]
        out: PathBuf,
        #[command(flatten)]
        names: NameArgs,
        /// Days each node certificate is valid (the CA gets ten years).
        #[arg(long, default_value_t = DEFAULT_NODE_DAYS)]
        days: u32,
        /// Replace existing files.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Args, Debug, Clone, Default)]
struct NameArgs {
    /// Extra DNS names, comma-separated (every node certificate also gets `nodeN` and,
    /// unless --no-local, `localhost`).
    #[arg(long, value_delimiter = ',')]
    dns: Vec<String>,
    /// Extra IP addresses, comma-separated (every node certificate also gets 127.0.0.1
    /// unless --no-local).
    #[arg(long, value_delimiter = ',')]
    ip: Vec<String>,
    /// Leave out localhost and 127.0.0.1.
    #[arg(long)]
    no_local: bool,
}

/// One certificate and its key, as written to disk.
#[derive(Debug, Clone, PartialEq)]
struct Written {
    cert: PathBuf,
    key: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    for line in run(cli.command)? {
        println!("{line}");
    }
    Ok(())
}

/// Carries out one command and returns what to tell the user.
fn run(command: Command) -> anyhow::Result<Vec<String>> {
    match command {
        Command::Ca {
            out,
            name,
            days,
            force,
        } => {
            let ca = make_ca(&out, &name, days, force)?;
            Ok(vec![
                format!("wrote {} and {}", ca.cert.display(), ca.key.display()),
                format!(
                    "keep {} safe: anyone holding it can make certificates your cluster trusts",
                    ca.key.display()
                ),
            ])
        }
        Command::Node {
            id,
            ca_dir,
            out,
            names,
            days,
            force,
        } => {
            let out = out.unwrap_or_else(|| ca_dir.clone());
            let node = make_node(&ca_dir, &out, id, &names, days, force)?;
            let mut lines = vec![format!(
                "wrote {} and {}",
                node.cert.display(),
                node.key.display()
            )];
            lines.extend(node_report(&ca_dir.join("ca.pem"), id, &node));
            Ok(lines)
        }
        Command::Cluster {
            nodes,
            out,
            names,
            days,
            force,
        } => {
            if nodes == 0 {
                bail!("--nodes must be at least 1");
            }
            let ca = make_ca(&out, DEFAULT_CA_NAME, DEFAULT_CA_DAYS, force)?;
            let mut lines = vec![format!(
                "wrote {} and {}",
                ca.cert.display(),
                ca.key.display()
            )];
            for id in 1..=nodes {
                let node = make_node(&out, &out, id, &names, days, force)?;
                lines.push(format!(
                    "wrote {} and {}",
                    node.cert.display(),
                    node.key.display()
                ));
            }
            lines.push(String::new());
            lines.extend(node_report(
                &ca.cert,
                1,
                &Written {
                    cert: out.join("node1.pem"),
                    key: out.join("node1.key"),
                },
            ));
            let others = match nodes {
                1 => None,
                2 => Some("node 2".to_string()),
                n => Some(format!("nodes 2 to {n}")),
            };
            lines.push(match others {
                Some(others) => format!(
                    "(and the same for {others} with their own files); keep {} safe",
                    ca.key.display()
                ),
                None => format!("keep {} safe", ca.key.display()),
            });
            Ok(lines)
        }
    }
}

/// The settings that use a node's files.
fn node_report(ca: &Path, id: u32, node: &Written) -> Vec<String> {
    vec![
        format!("node {id}, peer mutual TLS:"),
        format!("  QUORUM_PEER_TLS_CA_FILE={}", ca.display()),
        format!("  QUORUM_PEER_TLS_CERT_FILE={}", node.cert.display()),
        format!("  QUORUM_PEER_TLS_KEY_FILE={}", node.key.display()),
        format!("node {id}, HTTPS API:"),
        format!("  QUORUM_TLS_CERT_FILE={}", node.cert.display()),
        format!("  QUORUM_TLS_KEY_FILE={}", node.key.display()),
    ]
}

fn check_days(days: u32) -> anyhow::Result<()> {
    if days == 0 || days > MAX_DAYS {
        bail!("--days must be between 1 and {MAX_DAYS}, got {days}");
    }
    Ok(())
}

/// Validity from an hour ago (so a peer whose clock is a little behind still accepts it) to
/// `days` from now.
fn validity(params: &mut CertificateParams, days: u32) {
    let now = OffsetDateTime::now_utc();
    params.not_before = now - Duration::hours(1);
    params.not_after = now + Duration::days(i64::from(days));
}

/// Refuses to replace existing files unless `force`.
fn refuse_overwrite(paths: &[&Path], force: bool) -> anyhow::Result<()> {
    if force {
        return Ok(());
    }
    for path in paths {
        if path.exists() {
            bail!(
                "{} already exists; pass --force to replace it",
                path.display()
            );
        }
    }
    Ok(())
}

/// Writes a certificate and its key. The key is readable by its owner only where the platform
/// has permission bits.
fn write_pair(
    cert_path: &Path,
    cert_pem: &str,
    key_path: &Path,
    key_pem: &str,
) -> anyhow::Result<()> {
    if let Some(dir) = cert_path.parent() {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("cannot create the directory {}", dir.display()))?;
    }
    std::fs::write(cert_path, cert_pem)
        .with_context(|| format!("cannot write {}", cert_path.display()))?;
    write_private(key_path, key_pem)?;
    Ok(())
}

fn write_private(path: &Path, pem: &str) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("cannot write {}", path.display()))?;
        file.write_all(pem.as_bytes())
            .with_context(|| format!("cannot write {}", path.display()))?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, pem).with_context(|| format!("cannot write {}", path.display()))
    }
}

/// Makes a new CA in `out`.
fn make_ca(out: &Path, name: &str, days: u32, force: bool) -> anyhow::Result<Written> {
    check_days(days)?;
    if name.trim().is_empty() {
        bail!("--name must not be empty");
    }
    let written = Written {
        cert: out.join("ca.pem"),
        key: out.join("ca.key"),
    };
    refuse_overwrite(&[&written.cert, &written.key], force)?;

    let key = KeyPair::generate().context("cannot generate the CA key")?;
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, name);
    // It signs node certificates only, never another CA.
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    validity(&mut params, days);
    let cert = params
        .self_signed(&key)
        .context("cannot sign the CA certificate")?;
    write_pair(
        &written.cert,
        &cert.pem(),
        &written.key,
        &key.serialize_pem(),
    )?;
    Ok(written)
}

/// The names a node certificate is valid for: `nodeN`, then localhost / 127.0.0.1 unless
/// `no_local`, then the extras. Duplicates are dropped; a bad name or address is an error.
fn node_names(id: u32, names: &NameArgs) -> anyhow::Result<(Vec<String>, Vec<IpAddr>)> {
    let mut dns = vec![format!("node{id}")];
    let mut ips: Vec<IpAddr> = Vec::new();
    if !names.no_local {
        dns.push("localhost".to_string());
        ips.push(IpAddr::from([127, 0, 0, 1]));
    }
    for name in &names.dns {
        let name = name.trim();
        if name.is_empty() {
            continue;
        }
        if name.parse::<IpAddr>().is_ok() {
            bail!("{name:?} is an IP address: give it with --ip, not --dns");
        }
        let valid = name.len() <= 253
            && name.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '*')
            });
        if !valid {
            bail!("{name:?} is not a valid DNS name");
        }
        if !dns.iter().any(|d| d.eq_ignore_ascii_case(name)) {
            dns.push(name.to_ascii_lowercase());
        }
    }
    for ip in &names.ip {
        let ip = ip.trim();
        if ip.is_empty() {
            continue;
        }
        let parsed: IpAddr = ip
            .parse()
            .map_err(|_| anyhow::anyhow!("{ip:?} is not an IP address"))?;
        if !ips.contains(&parsed) {
            ips.push(parsed);
        }
    }
    Ok((dns, ips))
}

/// The URI name that ties a node certificate to its node id; the node reads it back (it is
/// `transport::tls::NODE_ID_URI_PREFIX`, kept here so the generator needs no network crates).
const NODE_ID_URI_PREFIX: &str = "urn:quorum:node:";

/// Makes a certificate for node `id`, signed by the CA in `ca_dir`, into `out`.
fn make_node(
    ca_dir: &Path,
    out: &Path,
    id: u32,
    names: &NameArgs,
    days: u32,
    force: bool,
) -> anyhow::Result<Written> {
    check_days(days)?;
    let (dns, ips) = node_names(id, names)?;
    let written = Written {
        cert: out.join(format!("node{id}.pem")),
        key: out.join(format!("node{id}.key")),
    };
    refuse_overwrite(&[&written.cert, &written.key], force)?;

    let ca_pem_path = ca_dir.join("ca.pem");
    let ca_key_path = ca_dir.join("ca.key");
    let ca_pem = std::fs::read_to_string(&ca_pem_path).with_context(|| {
        format!(
            "cannot read the CA certificate {} (make one with `certgen ca`)",
            ca_pem_path.display()
        )
    })?;
    let ca_key_pem = std::fs::read_to_string(&ca_key_path)
        .with_context(|| format!("cannot read the CA key {}", ca_key_path.display()))?;
    let ca_key = KeyPair::from_pem(&ca_key_pem)
        .map_err(|e| anyhow::anyhow!("{} is not a usable key: {e}", ca_key_path.display()))?;
    let ca_params = CertificateParams::from_ca_cert_pem(&ca_pem).map_err(|e| {
        anyhow::anyhow!(
            "{} is not a usable CA certificate: {e}",
            ca_pem_path.display()
        )
    })?;
    if !matches!(ca_params.is_ca, IsCa::Ca(_)) {
        bail!("{} is not a CA certificate", ca_pem_path.display());
    }
    if !key_matches_certificate(&ca_pem, &ca_key) {
        bail!(
            "{} does not belong to {}",
            ca_key_path.display(),
            ca_pem_path.display()
        );
    }
    // Re-signing the CA's own parameters with its key gives an issuer with the same name and
    // key as the real ca.pem, which is all that signing a certificate uses.
    let issuer = ca_params
        .self_signed(&ca_key)
        .context("cannot use the CA to sign")?;

    let key = KeyPair::generate().context("cannot generate the node key")?;
    let mut params = CertificateParams::new(dns)?;
    for ip in ips {
        params.subject_alt_names.push(SanType::IpAddress(ip));
    }
    // Ties the certificate to this node id: peers refuse it for any other node.
    params.subject_alt_names.push(SanType::URI(
        format!("{NODE_ID_URI_PREFIX}{id}")
            .try_into()
            .context("cannot encode the node id name")?,
    ));
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, format!("quorum-node{id}"));
    params.is_ca = IsCa::ExplicitNoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.use_authority_key_identifier_extension = true;
    validity(&mut params, days);
    let cert = params
        .signed_by(&key, &issuer, &ca_key)
        .context("cannot sign the node certificate")?;
    write_pair(
        &written.cert,
        &cert.pem(),
        &written.key,
        &key.serialize_pem(),
    )?;
    Ok(written)
}

/// Whether `key` is the key of the certificate in `cert_pem`: compares the public key the
/// certificate carries with the key's own.
fn key_matches_certificate(cert_pem: &str, key: &KeyPair) -> bool {
    // rcgen does not hand back a parsed certificate's public key, so look for it in the DER:
    // the certificate's SubjectPublicKeyInfo holds the key's raw public key bytes (65 bytes
    // for P-256), which do not occur anywhere else by chance.
    let Some(der) = pem_to_der(cert_pem) else {
        return false;
    };
    let public = key.public_key_raw();
    !public.is_empty() && der.windows(public.len()).any(|w| w == public)
}

/// The DER bytes of the first PEM block.
fn pem_to_der(pem: &str) -> Option<Vec<u8>> {
    let body: String = pem
        .lines()
        .skip_while(|l| !l.starts_with("-----BEGIN"))
        .skip(1)
        .take_while(|l| !l.starts_with("-----END"))
        .collect();
    base64_decode(body.trim())
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let mut buffer = 0u32;
    let mut bits = 0;
    for byte in text.bytes() {
        if byte == b'=' {
            break;
        }
        let value = ALPHABET.iter().position(|&c| c == byte)? as u32;
        buffer = (buffer << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{RequestVoteRequest, RpcMessage};
    use transport::{bind, Connection, PeerTls};

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("quorum-certgen-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn the_cluster_report_names_each_file_once_and_the_other_nodes_in_words() {
        for (nodes, last) in [
            (1, "keep "),
            (2, "(and the same for node 2 with their own files); keep "),
            (
                5,
                "(and the same for nodes 2 to 5 with their own files); keep ",
            ),
        ] {
            let dir = scratch(&format!("report-{nodes}"));
            let lines = run(parse(&[
                "cluster",
                "--nodes",
                &nodes.to_string(),
                "--out",
                dir.to_str().unwrap(),
            ]))
            .unwrap();
            let node1 = lines.iter().filter(|l| l.contains("node1.pem and")).count();
            assert_eq!(node1, 1, "{lines:#?}");
            let wrote = lines.iter().filter(|l| l.starts_with("wrote ")).count();
            assert_eq!(wrote, nodes as usize + 1, "the CA and each node, once");
            assert!(lines.last().unwrap().starts_with(last), "{lines:#?}");
            assert!(!lines.iter().any(|l| l.contains("..=")));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    fn parse(args: &[&str]) -> Command {
        Cli::try_parse_from(std::iter::once("certgen").chain(args.iter().copied()))
            .unwrap()
            .command
    }

    fn peer_tls(dir: &Path, id: u32) -> PeerTls {
        PeerTls::from_files(
            &dir.join("ca.pem"),
            &dir.join(format!("node{id}.pem")),
            &dir.join(format!("node{id}.key")),
        )
        .unwrap()
    }

    /// Node `a` dials node `b` over mutual TLS at `host` and sends one message.
    async fn round_trip(a: PeerTls, b: PeerTls, host: &str) -> Result<(), String> {
        let b_id = b.node_id()?;
        let listener = bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut conn = Connection::accept_tls(tcp, &b).await?;
            conn.recv().await
        });
        let mut conn = Connection::connect_tls(&format!("{host}:{port}"), Some(b_id), &a)
            .await
            .map_err(|e| e.to_string())?;
        conn.send(&RpcMessage::RequestVote(RequestVoteRequest {
            term: 4,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        }))
        .await
        .map_err(|e| e.to_string())?;
        match server.await.unwrap() {
            Ok(RpcMessage::RequestVote(req)) if req.term == 4 => Ok(()),
            other => Err(format!("{other:?}")),
        }
    }

    #[tokio::test]
    async fn a_generated_cluster_talks_over_peer_mutual_tls() {
        let dir = scratch("cluster");
        let out = dir.to_str().unwrap();
        let lines = run(parse(&["cluster", "--nodes", "3", "--out", out])).unwrap();
        assert!(lines.iter().any(|l| l.contains("QUORUM_PEER_TLS_CA_FILE")));
        for id in 1..=3 {
            assert!(dir.join(format!("node{id}.pem")).exists());
            assert!(dir.join(format!("node{id}.key")).exists());
        }
        round_trip(peer_tls(&dir, 1), peer_tls(&dir, 2), "127.0.0.1")
            .await
            .unwrap();
        round_trip(peer_tls(&dir, 3), peer_tls(&dir, 1), "localhost")
            .await
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_node_id_name_is_the_one_the_node_reads() {
        assert_eq!(NODE_ID_URI_PREFIX, transport::tls::NODE_ID_URI_PREFIX);
    }

    #[test]
    fn every_node_certificate_is_tied_to_its_node_id() {
        let dir = scratch("ids");
        let out = dir.to_str().unwrap();
        run(parse(&["cluster", "--nodes", "3", "--out", out])).unwrap();
        run(parse(&["node", "--id", "42", "--ca-dir", out])).unwrap();
        for id in [1, 2, 3, 42] {
            // The URI name itself, not just the older common name the node also accepts.
            use x509_parser::prelude::{GeneralName, X509Certificate};
            let pem = std::fs::read(dir.join(format!("node{id}.pem"))).unwrap();
            let (_, pem) = x509_parser::pem::parse_x509_pem(&pem).unwrap();
            let cert: X509Certificate = pem.parse_x509().unwrap();
            let uri = format!("{NODE_ID_URI_PREFIX}{id}");
            let names = cert.subject_alternative_name().unwrap().unwrap();
            assert!(
                names
                    .value
                    .general_names
                    .iter()
                    .any(|n| matches!(n, GeneralName::URI(u) if *u == uri)),
                "node {id}'s certificate lacks {uri}"
            );
            let tls = peer_tls(&dir, id);
            assert_eq!(tls.node_id(), Ok(id));
            assert!(tls.check_node_id(id).is_ok());
            assert!(tls.check_node_id(id + 1).is_err());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_node_added_later_is_signed_by_the_same_ca_and_trusted() {
        let dir = scratch("later");
        let out = dir.to_str().unwrap();
        run(parse(&["ca", "--out", out])).unwrap();
        run(parse(&["node", "--id", "1", "--ca-dir", out])).unwrap();
        run(parse(&[
            "node",
            "--id",
            "7",
            "--ca-dir",
            out,
            "--dns",
            "db7.internal",
            "--ip",
            "10.0.0.7",
        ]))
        .unwrap();
        round_trip(peer_tls(&dir, 7), peer_tls(&dir, 1), "127.0.0.1")
            .await
            .unwrap();
        round_trip(peer_tls(&dir, 1), peer_tls(&dir, 7), "localhost")
            .await
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_certificate_from_another_ca_is_not_trusted() {
        let ours = scratch("ours");
        let theirs = scratch("theirs");
        run(parse(&[
            "cluster",
            "--nodes",
            "1",
            "--out",
            ours.to_str().unwrap(),
        ]))
        .unwrap();
        run(parse(&[
            "cluster",
            "--nodes",
            "1",
            "--out",
            theirs.to_str().unwrap(),
        ]))
        .unwrap();
        // Same file names, different CAs: they must refuse each other.
        let result = round_trip(peer_tls(&theirs, 1), peer_tls(&ours, 1), "127.0.0.1").await;
        assert!(result.is_err());
        let _ = std::fs::remove_dir_all(&ours);
        let _ = std::fs::remove_dir_all(&theirs);
    }

    #[tokio::test]
    async fn without_local_names_the_certificate_is_not_valid_for_localhost() {
        let dir = scratch("nolocal");
        let out = dir.to_str().unwrap();
        run(parse(&["ca", "--out", out])).unwrap();
        run(parse(&["node", "--id", "1", "--ca-dir", out])).unwrap();
        run(parse(&["node", "--id", "2", "--ca-dir", out, "--no-local"])).unwrap();
        // Node 2's certificate only names node2, so dialing it at 127.0.0.1 is refused.
        let result = round_trip(peer_tls(&dir, 1), peer_tls(&dir, 2), "127.0.0.1").await;
        assert!(result.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn existing_files_are_never_overwritten_without_force() {
        let dir = scratch("force");
        let out = dir.to_str().unwrap();
        run(parse(&["ca", "--out", out])).unwrap();
        let key_before = std::fs::read(dir.join("ca.key")).unwrap();
        let e = run(parse(&["ca", "--out", out])).unwrap_err().to_string();
        assert!(e.contains("already exists") && e.contains("--force"), "{e}");
        assert_eq!(std::fs::read(dir.join("ca.key")).unwrap(), key_before);

        run(parse(&["node", "--id", "1", "--ca-dir", out])).unwrap();
        let e = run(parse(&["node", "--id", "1", "--ca-dir", out]))
            .unwrap_err()
            .to_string();
        assert!(e.contains("node1.pem already exists"), "{e}");
        run(parse(&["node", "--id", "1", "--ca-dir", out, "--force"])).unwrap();

        run(parse(&["ca", "--out", out, "--force"])).unwrap();
        assert_ne!(std::fs::read(dir.join("ca.key")).unwrap(), key_before);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_node_certificate_needs_an_existing_ca() {
        let dir = scratch("noca");
        let e = run(parse(&[
            "node",
            "--id",
            "1",
            "--ca-dir",
            dir.to_str().unwrap(),
        ]))
        .unwrap_err()
        .to_string();
        assert!(e.contains("certgen ca"), "{e}");
    }

    #[test]
    fn a_ca_key_that_is_not_the_certificates_is_refused() {
        let a = scratch("mismatch-a");
        let b = scratch("mismatch-b");
        run(parse(&["ca", "--out", a.to_str().unwrap()])).unwrap();
        run(parse(&["ca", "--out", b.to_str().unwrap()])).unwrap();
        std::fs::copy(b.join("ca.key"), a.join("ca.key")).unwrap();
        let e = run(parse(&[
            "node",
            "--id",
            "1",
            "--ca-dir",
            a.to_str().unwrap(),
        ]))
        .unwrap_err()
        .to_string();
        assert!(e.contains("does not belong"), "{e}");
        assert!(!a.join("node1.pem").exists());
        let _ = std::fs::remove_dir_all(&a);
        let _ = std::fs::remove_dir_all(&b);
    }

    #[test]
    fn a_node_certificate_cannot_be_used_as_the_ca() {
        let dir = scratch("notca");
        let out = dir.to_str().unwrap();
        run(parse(&["cluster", "--nodes", "1", "--out", out])).unwrap();
        std::fs::copy(dir.join("node1.pem"), dir.join("ca.pem")).unwrap();
        std::fs::copy(dir.join("node1.key"), dir.join("ca.key")).unwrap();
        assert!(run(parse(&["node", "--id", "2", "--ca-dir", out])).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn names_are_checked_and_deduplicated() {
        let names = |dns: &[&str], ip: &[&str], no_local: bool| NameArgs {
            dns: dns.iter().map(|s| s.to_string()).collect(),
            ip: ip.iter().map(|s| s.to_string()).collect(),
            no_local,
        };
        let (dns, ips) = node_names(
            3,
            &names(
                &["Node3", "db.example.com", ""],
                &["10.0.0.3", "127.0.0.1"],
                false,
            ),
        )
        .unwrap();
        assert_eq!(dns, ["node3", "localhost", "db.example.com"]);
        assert_eq!(
            ips,
            [IpAddr::from([127, 0, 0, 1]), IpAddr::from([10, 0, 0, 3])]
        );
        let (dns, ips) = node_names(3, &names(&[], &[], true)).unwrap();
        assert_eq!(dns, ["node3"]);
        assert!(ips.is_empty());
        assert!(node_names(1, &names(&["10.0.0.1"], &[], false)).is_err());
        assert!(node_names(1, &names(&["bad name"], &[], false)).is_err());
        assert!(node_names(1, &names(&["-bad.example"], &[], false)).is_err());
        assert!(node_names(1, &names(&[], &["999.1.1.1"], false)).is_err());
    }

    #[test]
    fn validity_and_counts_are_checked() {
        let dir = scratch("days");
        let out = dir.to_str().unwrap();
        assert!(run(parse(&["ca", "--out", out, "--days", "0"])).is_err());
        assert!(run(parse(&["ca", "--out", out, "--days", "36501"])).is_err());
        assert!(run(parse(&["cluster", "--nodes", "0", "--out", out])).is_err());
        assert!(run(parse(&["ca", "--out", out, "--name", " "])).is_err());
        assert!(!dir.join("ca.key").exists());
    }

    #[cfg(unix)]
    #[test]
    fn private_keys_are_readable_by_their_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("perm");
        run(parse(&[
            "cluster",
            "--nodes",
            "1",
            "--out",
            dir.to_str().unwrap(),
        ]))
        .unwrap();
        for key in ["ca.key", "node1.key"] {
            let mode = std::fs::metadata(dir.join(key))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0, "{key}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
