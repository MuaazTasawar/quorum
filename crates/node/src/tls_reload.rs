//! Certificates replaced while the node runs.
//!
//! Certificates expire, and replacing one should not mean restarting every node. The node reads
//! its certificate, key and CA files again every `QUORUM_TLS_RELOAD_SECS` seconds (default 10,
//! `0` turns it off) and, when their contents changed, loads them:
//!
//! * if they load (and, for the peer port, the certificate is still this node's), connections
//!   made from then on use them; connections already open keep the certificate they were made
//!   with;
//! * if they do not (a half-written file, a key that does not belong to the certificate, another
//!   node's certificate), the certificate in use **stays**, and a warning says why, once for each
//!   new set of contents. A node never loses TLS, or its working certificate, to a bad file.
//!
//! The files are compared by contents, not by modification time: that also notices a file
//! replaced by a rename or behind a symbolic link, as secret stores and Kubernetes do.
//!
//! What is in service, and whether newer files were refused, is kept in a [`CertificateStatus`]
//! for `/metrics`, so that an alert can go off before a certificate expires.

use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use transport::ValidUntil;

/// How often the certificate files are checked, unless `QUORUM_TLS_RELOAD_SECS` says otherwise.
pub const DEFAULT_RELOAD_INTERVAL: Duration = Duration::from_secs(10);
/// The longest interval accepted: a day.
pub const MAX_RELOAD_SECS: u64 = 24 * 60 * 60;

/// When a certificate stops being valid, or why that could not be read from it.
type Expiry = Result<ValidUntil, String>;

/// Loads the files again and, if they can be used, puts them in service. Gives when the new
/// certificate stops being valid, or why the files were refused.
type Reload = Box<dyn FnMut() -> Result<Expiry, String> + Send>;

/// What `/metrics` says about one set of certificate files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertificateReport {
    /// Which port presents the certificate: `api` or `peer`.
    pub endpoint: &'static str,
    /// When the certificate in service stops being valid, in seconds since 1970; `None` if that
    /// could not be read from it.
    pub expires_at: Option<i64>,
    /// Whether the files on disk are ones the node refused, so an older certificate is in use.
    pub files_refused: bool,
}

/// A [`CertificateReport`] kept current by the [`CertificateWatch`] it belongs to.
pub struct CertificateStatus(Mutex<CertificateReport>);

impl CertificateStatus {
    fn new(endpoint: &'static str, expiry: &Expiry) -> Arc<Self> {
        Arc::new(Self(Mutex::new(CertificateReport {
            endpoint,
            expires_at: expiry.as_ref().ok().map(|until| until.unix_seconds),
            files_refused: false,
        })))
    }

    pub fn report(&self) -> CertificateReport {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn update(&self, change: impl FnOnce(&mut CertificateReport)) {
        change(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()));
    }
}

/// One set of certificate files and what to do when they change.
pub struct CertificateWatch {
    /// What these certificates are for, in log lines: "HTTP API" or "peer port".
    what: &'static str,
    files: Vec<PathBuf>,
    /// The contents in service.
    in_service: u64,
    /// Contents that were refused, so the warning is not repeated on every check.
    refused: Option<u64>,
    reload: Reload,
    status: Arc<CertificateStatus>,
}

/// What one check found.
#[derive(Debug, PartialEq, Eq)]
pub enum Checked {
    Unchanged,
    /// New files are in service; the certificate is valid until the given time.
    Reloaded(String),
    /// New files could not be used, for the reason given; the old ones stay.
    Refused(String),
    /// The files are still the ones refused before.
    StillRefused,
}

/// A digest of the files' contents. A file that cannot be read counts as its error, so that it
/// changing back to readable is noticed.
fn fingerprint(files: &[PathBuf]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for file in files {
        match std::fs::read(file) {
            Ok(bytes) => (0u8, bytes).hash(&mut hasher),
            Err(e) => (1u8, e.kind().to_string()).hash(&mut hasher),
        }
    }
    hasher.finish()
}

impl CertificateWatch {
    /// Watches `files`, whose current contents are the ones in service and expire at `expiry`.
    /// `what` names them in log lines, `endpoint` in metrics.
    fn new(
        what: &'static str,
        endpoint: &'static str,
        files: Vec<PathBuf>,
        expiry: &Expiry,
        reload: Reload,
    ) -> Self {
        let in_service = fingerprint(&files);
        Self {
            what,
            files,
            in_service,
            refused: None,
            reload,
            status: CertificateStatus::new(endpoint, expiry),
        }
    }

    /// The state of these certificates, which stays current for as long as this watch is used.
    pub fn status(&self) -> Arc<CertificateStatus> {
        self.status.clone()
    }

    /// The HTTP API's certificate and key, put in service in `tls`.
    pub fn api(cert: PathBuf, key: PathBuf, tls: crate::tls::ServerTls) -> Self {
        let files = vec![cert.clone(), key.clone()];
        let expiry = crate::tls::pem_file_valid_until(&cert);
        Self::new(
            "HTTP API",
            "api",
            files,
            &expiry,
            Box::new(move || {
                let config =
                    crate::tls::load_server_config(&cert, &key).map_err(|e| e.to_string())?;
                // Read before the swap: an unreadable date must not leave it half done.
                let until = crate::tls::pem_file_valid_until(&cert);
                tls.replace(config);
                Ok(until)
            }),
        )
    }

    /// The peer port's CA, certificate and key, put in service in `tls` (and so in every clone
    /// of it). The certificate must still be node `node_id`'s.
    pub fn peer(
        ca: PathBuf,
        cert: PathBuf,
        key: PathBuf,
        node_id: raft_core::NodeId,
        tls: Arc<transport::PeerTls>,
    ) -> Self {
        let files = vec![ca.clone(), cert.clone(), key.clone()];
        let expiry = tls.valid_until();
        Self::new(
            "peer port",
            "peer",
            files,
            &expiry,
            Box::new(move || {
                let newer =
                    transport::PeerTls::from_files(&ca, &cert, &key).map_err(|e| e.to_string())?;
                newer.check_node_id(node_id).map_err(|e| e.to_string())?;
                let until = newer.valid_until();
                tls.replace_with(&newer);
                Ok(until)
            }),
        )
    }

    /// Looks at the files once and acts on what changed.
    pub fn check(&mut self) -> Checked {
        let now = fingerprint(&self.files);
        if now == self.in_service {
            self.refused = None;
            self.status.update(|s| s.files_refused = false);
            return Checked::Unchanged;
        }
        if self.refused == Some(now) {
            return Checked::StillRefused;
        }
        match (self.reload)() {
            Ok(expiry) => {
                self.in_service = now;
                self.refused = None;
                self.status.update(|s| {
                    s.files_refused = false;
                    s.expires_at = expiry.as_ref().ok().map(|until| until.unix_seconds);
                });
                Checked::Reloaded(expiry.map_or_else(|e| e, |until| until.text))
            }
            Err(why) => {
                self.refused = Some(now);
                self.status.update(|s| s.files_refused = true);
                Checked::Refused(why)
            }
        }
    }

    /// [`check`](Self::check), and says in the log what happened.
    pub fn check_and_log(&mut self) -> Checked {
        let checked = self.check();
        match &checked {
            Checked::Reloaded(until) => tracing::info!(
                certificates = self.what,
                valid_until = %until,
                "new TLS certificate in use for new connections"
            ),
            Checked::Refused(why) => tracing::warn!(
                certificates = self.what,
                error = %why,
                "the changed TLS files cannot be used; the certificate in use stays"
            ),
            Checked::Unchanged | Checked::StillRefused => {}
        }
        checked
    }
}

/// Checks `watches` every `every` for as long as the node runs.
pub fn spawn(mut watches: Vec<CertificateWatch>, every: Duration) {
    if watches.is_empty() {
        return;
    }
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(every);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            // File reads and certificate parsing are blocking work; keep them off the runtime's
            // worker threads.
            watches = tokio::task::spawn_blocking(move || {
                for watch in &mut watches {
                    watch.check_and_log();
                }
                watches
            })
            .await
            .expect("checking certificate files does not panic");
        }
    });
}

/// Parses `QUORUM_TLS_RELOAD_SECS`: `None` means the files are not watched.
pub fn parse_reload_interval(raw: Option<&str>) -> anyhow::Result<Option<Duration>> {
    let Some(raw) = raw else {
        return Ok(Some(DEFAULT_RELOAD_INTERVAL));
    };
    let secs: u64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("QUORUM_TLS_RELOAD_SECS must be a whole number of seconds, got {raw:?}")
    })?;
    if secs > MAX_RELOAD_SECS {
        anyhow::bail!(
            "QUORUM_TLS_RELOAD_SECS is at most {MAX_RELOAD_SECS} (a day), got {secs}; 0 turns \
             reloading off"
        );
    }
    Ok((secs > 0).then(|| Duration::from_secs(secs)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("quorum-reload-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A certificate end at 100 seconds for each byte of `text`.
    fn until(text: &str) -> ValidUntil {
        ValidUntil {
            unix_seconds: 100 * text.len() as i64,
            text: text.into(),
        }
    }

    /// A watch on one file whose reload accepts any contents but "bad", counting its calls.
    fn watch_of(file: &Path) -> (CertificateWatch, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let path = file.to_path_buf();
        let watch = CertificateWatch::new(
            "test",
            "api",
            vec![file.to_path_buf()],
            &Ok(until(&std::fs::read_to_string(file).unwrap())),
            Box::new(move || {
                counted.fetch_add(1, Ordering::SeqCst);
                match std::fs::read_to_string(&path) {
                    Ok(text) if text == "undated" => Ok(Err("no date".into())),
                    Ok(text) if text != "bad" => Ok(Ok(until(&text))),
                    Ok(_) => Err("bad contents".into()),
                    Err(e) => Err(e.to_string()),
                }
            }),
        );
        (watch, calls)
    }

    #[test]
    fn unchanged_files_are_not_loaded_again() {
        let d = dir("same");
        let file = d.join("cert.pem");
        std::fs::write(&file, "one").unwrap();
        let (mut watch, calls) = watch_of(&file);
        assert_eq!(watch.check(), Checked::Unchanged);
        // Written again with the same contents: still nothing to do.
        std::fs::write(&file, "one").unwrap();
        assert_eq!(watch.check(), Checked::Unchanged);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn new_contents_are_loaded_once() {
        let d = dir("new");
        let file = d.join("cert.pem");
        std::fs::write(&file, "one").unwrap();
        let (mut watch, calls) = watch_of(&file);
        std::fs::write(&file, "two").unwrap();
        assert_eq!(watch.check(), Checked::Reloaded("two".into()));
        assert_eq!(watch.check(), Checked::Unchanged);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn refused_contents_are_reported_once_and_tried_again_when_they_change() {
        let d = dir("bad");
        let file = d.join("cert.pem");
        std::fs::write(&file, "one").unwrap();
        let (mut watch, calls) = watch_of(&file);

        std::fs::write(&file, "bad").unwrap();
        assert_eq!(watch.check(), Checked::Refused("bad contents".into()));
        assert_eq!(watch.check(), Checked::StillRefused);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // A missing file is a change too, and refused.
        std::fs::remove_file(&file).unwrap();
        assert!(matches!(watch.check(), Checked::Refused(_)));

        std::fs::write(&file, "three").unwrap();
        assert_eq!(watch.check(), Checked::Reloaded("three".into()));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn going_back_to_the_files_in_service_clears_a_refusal() {
        let d = dir("back");
        let file = d.join("cert.pem");
        std::fs::write(&file, "one").unwrap();
        let (mut watch, calls) = watch_of(&file);
        std::fs::write(&file, "bad").unwrap();
        assert!(matches!(watch.check(), Checked::Refused(_)));
        std::fs::write(&file, "one").unwrap();
        assert_eq!(watch.check(), Checked::Unchanged);
        // The same bad file again is reported again: it is news after the good one.
        std::fs::write(&file, "bad").unwrap();
        assert!(matches!(watch.check(), Checked::Refused(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn the_status_follows_the_certificate_in_service() {
        let d = dir("status");
        let file = d.join("cert.pem");
        std::fs::write(&file, "one").unwrap();
        let (mut watch, _) = watch_of(&file);
        let status = watch.status();
        let report = |expires_at, files_refused| CertificateReport {
            endpoint: "api",
            expires_at,
            files_refused,
        };
        assert_eq!(status.report(), report(Some(300), false));

        // Refused files leave the old certificate, and its end, in place, and say so for as
        // long as they are there.
        std::fs::write(&file, "bad").unwrap();
        for _ in 0..2 {
            watch.check();
            assert_eq!(status.report(), report(Some(300), true));
        }
        // Putting the old files back ends it, and so do new ones that can be used.
        std::fs::write(&file, "one").unwrap();
        watch.check();
        assert_eq!(status.report(), report(Some(300), false));
        std::fs::write(&file, "bad").unwrap();
        watch.check();
        std::fs::write(&file, "fourth").unwrap();
        watch.check();
        assert_eq!(status.report(), report(Some(600), false));

        // No date is better than the previous certificate's.
        std::fs::write(&file, "undated").unwrap();
        assert_eq!(watch.check(), Checked::Reloaded("no date".into()));
        assert_eq!(status.report(), report(None, false));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn the_reload_interval_is_checked() {
        assert_eq!(
            parse_reload_interval(None).unwrap(),
            Some(DEFAULT_RELOAD_INTERVAL)
        );
        assert_eq!(
            parse_reload_interval(Some(" 30 ")).unwrap(),
            Some(Duration::from_secs(30))
        );
        assert_eq!(parse_reload_interval(Some("0")).unwrap(), None);
        assert!(parse_reload_interval(Some("86400")).unwrap().is_some());
        for bad in ["86401", "-1", "ten", ""] {
            let e = parse_reload_interval(Some(bad)).unwrap_err().to_string();
            assert!(e.contains("QUORUM_TLS_RELOAD_SECS"), "{bad}: {e}");
        }
    }
}
