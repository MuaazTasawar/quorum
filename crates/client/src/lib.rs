//! A client for a Quorum cluster.
//!
//! It finds the leader on its own, follows redirects, and, unlike a bare HTTP call,
//! tells the caller exactly what is known about a request that did not succeed:
//!
//! * [`ClientError::Rejected`], [`ClientError::InvalidKey`]: the request can never
//!   succeed as sent. Nothing was applied. It is not retried.
//! * [`ClientError::Unavailable`], [`ClientError::NoLeaderReachable`]: nothing was
//!   applied, and trying again later may work. The client has already retried with
//!   backoff before reporting these.
//! * [`ClientError::OutcomeUnknown`]: a write or membership change was sent and the
//!   cluster did not say whether it took effect. It may have. The client does NOT
//!   resend it by default (see [`ClientConfig::retry_unknown_writes`]); the caller
//!   decides, because only the caller knows whether doing it twice is harmless.
//!
//! With a client session ([`QuorumClient::open_session`]) that last case mostly goes away:
//! every `put`, `delete` and `commit` carries a number the cluster remembers, so the client can resend a
//! write whose outcome is unknown and the cluster applies it at most once. `OutcomeUnknown`
//! is then only reported when every retry has run out.

pub mod leader_tracking;
mod read_spreading;

use leader_tracking::LeaderTracker;
use raft_core::NodeId;
use read_spreading::ReadSpreader;
use reqwest::header::{ACCEPT, CONTENT_TYPE, RETRY_AFTER};
use reqwest::Url;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use storage::{base64, Check, Expected, Write};

const RAW: &str = "application/octet-stream";
const CLIENT_ID_HEADER: &str = "quorum-client-id";
const ANSWERED_BY_HEADER: &str = "quorum-answered-by";
const SEQ_HEADER: &str = "quorum-seq";
const TTL_HEADER: &str = "quorum-ttl-ms";
/// Keys in one page when [`QuorumClient::list`] reads them all: the most a node gives.
const PAGE_KEYS: usize = 1000;
const FIRST_UNANSWERED_HEADER: &str = "quorum-first-unanswered";

/// How the client behaves when things go wrong.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// How long to wait for one node to answer one request. The cluster's own request
    /// timeout (3 seconds by default) is shorter, so a healthy node answers, if only
    /// with an error, before this fires. Membership changes get ten times as long.
    pub request_timeout: Duration,
    /// How long a node may be out of reach before it is given up, well before `request_timeout`.
    ///
    /// A machine that lost its power or its network does not refuse a request: nothing comes back
    /// at all. So when an answer takes long, the client asks the node whether it is there, and
    /// goes on waiting only if it is. A slow answer from a node that is there is not affected.
    pub unresponsive_after: Duration,
    /// How many times to go through the list of nodes before giving up on a request
    /// that keeps meeting retryable conditions (an overloaded node, an election in
    /// progress, no node reachable).
    pub max_attempts: u32,
    /// The pause before the second pass; it doubles each time, up to `max_backoff`.
    pub initial_backoff: Duration,
    /// The longest pause between passes. A `Retry-After` from the cluster is honoured
    /// but never waited for longer than this.
    pub max_backoff: Duration,
    /// Whether to resend a write (or membership change) whose outcome is unknown.
    ///
    /// Writes made in a client session ([`QuorumClient::open_session`]) are always resent,
    /// whatever this says: the cluster recognises the copy and applies it once.
    ///
    /// A transaction with checks outside a session is never resent, whatever this says: if the
    /// first copy went through, its checks no longer hold, and the answer to the second would be
    /// "nothing was written".
    ///
    /// Off by default, and for a reason. The cluster does not recognise a repeated
    /// request: if the first copy did take effect and something else wrote the key since,
    /// resending puts the OLD value back on top of the newer one. Turn this on only when
    /// that cannot matter, for example when every write to a key carries the full value
    /// and nothing else writes it.
    pub retry_unknown_writes: bool,
    /// Whether to spread reads over all the nodes instead of sending them to the leader.
    ///
    /// Reads stay just as current. It takes nodes started with `QUORUM_FOLLOWER_READS=true`; a
    /// read that another node does not answer goes to the leader as usual, so without that
    /// setting this only costs a wasted request now and then. Off by default.
    pub read_from_any_node: bool,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(5),
            unresponsive_after: Duration::from_secs(2),
            max_attempts: 5,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(2),
            retry_unknown_writes: false,
            read_from_any_node: false,
        }
    }
}

/// Writes that take effect together, and only if every check holds. Nobody ever sees some of
/// them without the others, and nothing comes between the checks and the writes.
///
/// ```
/// use client::Transaction;
/// // Move 10 from one account to the other, if both still hold what was read.
/// let transfer = Transaction::new()
///     .if_value("alice", "100")
///     .if_value("bob", "20")
///     .put("alice", "90")
///     .put("bob", "30");
/// # let _ = transfer;
/// ```
///
/// A value that changed and changed back passes a check. Where that matters, keep a counter in
/// the value that every write raises.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[must_use = "a transaction does nothing until it is committed"]
pub struct Transaction {
    inner: storage::Transaction,
    /// Which writes expire: by position, after how many milliseconds.
    ttls: BTreeMap<u32, u64>,
}

impl Transaction {
    pub fn new() -> Self {
        Self::default()
    }

    fn check(mut self, key: impl Into<String>, expected: Expected) -> Self {
        let key = key.into();
        self.inner.checks.push(Check { key, expected });
        self
    }

    fn write(mut self, key: impl Into<String>, value: Option<Vec<u8>>) -> Self {
        let key = key.into();
        self.inner.writes.push(Write { key, value });
        self
    }

    /// Only if the key holds exactly this value.
    pub fn if_value(self, key: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        self.check(key, Expected::Value(value.as_ref().to_vec()))
    }

    /// Only if the key does not exist.
    pub fn if_absent(self, key: impl Into<String>) -> Self {
        self.check(key, Expected::Absent)
    }

    /// Only if the key exists, whatever it holds.
    pub fn if_exists(self, key: impl Into<String>) -> Self {
        self.check(key, Expected::Present)
    }

    /// Sets a key. Each key can be written once in a transaction.
    pub fn put(self, key: impl Into<String>, value: impl AsRef<[u8]>) -> Self {
        self.write(key, Some(value.as_ref().to_vec()))
    }

    /// Sets a key that expires after `ttl`, as [`QuorumClient::put_expiring`] does.
    pub fn put_expiring(
        mut self,
        key: impl Into<String>,
        value: impl AsRef<[u8]>,
        ttl: Duration,
    ) -> Self {
        self.ttls
            .insert(self.inner.writes.len() as u32, whole_ms(ttl));
        self.put(key, value)
    }

    /// Deletes a key. No error if it does not exist: check for that with
    /// [`if_exists`](Self::if_exists).
    pub fn delete(self, key: impl Into<String>) -> Self {
        self.write(key, None)
    }

    /// What `POST /transactions` takes. Values always as base64, so that the server's size limit
    /// means the same whatever they hold.
    fn to_json(&self) -> serde_json::Value {
        let checks = self.inner.checks.iter().map(|c| match &c.expected {
            Expected::Absent => serde_json::json!({ "key": c.key, "exists": false }),
            Expected::Present => serde_json::json!({ "key": c.key, "exists": true }),
            Expected::Value(value) => {
                serde_json::json!({ "key": c.key, "value_b64": base64::encode(value) })
            }
        });
        let writes = (0u32..).zip(&self.inner.writes);
        let writes = writes.map(|(position, w)| match &w.value {
            None => serde_json::json!({ "key": w.key, "delete": true }),
            Some(value) => {
                let mut write =
                    serde_json::json!({ "key": w.key, "value_b64": base64::encode(value) });
                if let Some(ttl_ms) = self.ttls.get(&position) {
                    write["ttl_ms"] = (*ttl_ms).into();
                }
                write
            }
        });
        serde_json::json!({
            "checks": checks.collect::<Vec<_>>(),
            "writes": writes.collect::<Vec<_>>(),
        })
    }
}

/// What became of a transaction the cluster decided on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Committed {
    /// Every check held, and all the writes are in effect.
    Yes,
    /// The check on this key did not hold, the first such. Nothing was written.
    Conflict { key: String },
}

/// A key found by [`QuorumClient::list`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyValue {
    pub key: String,
    pub value: Vec<u8>,
    /// When the key expires, in milliseconds since the Unix epoch, if it does.
    pub expires_at_ms: Option<u64>,
}

/// Some of the keys that start with a prefix, in order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListPage {
    pub entries: Vec<KeyValue>,
    /// Give this to [`QuorumClient::list_page`] to get the page after this one; `None` if there
    /// is none.
    pub next: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The key breaks the store's rules. Nothing was sent.
    #[error("invalid key: {0}")]
    InvalidKey(String),
    /// The transaction can never be accepted: no writes, too many checks and writes, a bad key,
    /// or a key written twice. Nothing was sent.
    #[error("invalid transaction: {0}")]
    InvalidTransaction(String),
    /// A key cannot expire after that time: it must be between a second and ten years. Nothing
    /// was sent.
    #[error("invalid time to live: {0}")]
    InvalidTtl(String),
    /// The cluster refused the request and will refuse it again unchanged: a bad
    /// request (400), an oversized value (413), an unsupported content type (415), a
    /// conflicting membership change (409), or a missing, wrong or too weak API token (401,
    /// 403; see [`QuorumClient::with_token`]). Nothing was applied.
    #[error("the cluster rejected the request ({status}): {message}")]
    Rejected { status: u16, message: String },
    /// The request was sent but the cluster did not say whether it took effect; it may
    /// or may not have. Check before doing it again (see `members` for membership
    /// changes), or read the key.
    #[error("the outcome is unknown, the request may or may not have taken effect: {message}")]
    OutcomeUnknown { message: String },
    /// The cluster is up but could not take the request (overloaded, still electing a
    /// leader, shutting down). Nothing was applied. The client retried with backoff
    /// before giving up.
    #[error("the cluster could not take the request right now: {message}")]
    Unavailable { message: String },
    /// No node answered usefully. Nothing was applied.
    #[error("no reachable node responded as leader after trying the whole cluster ({detail})")]
    NoLeaderReachable { detail: String },
    /// `get` was used on a value that is not valid UTF-8. Use `get_bytes`.
    #[error("the value is not valid UTF-8 text; read it with get_bytes")]
    NotUtf8,
    /// The API token holds characters that cannot be sent in a header. A token is printable
    /// ASCII without spaces, exactly as written in the node's token file.
    #[error("the API token holds characters that cannot be sent; use it exactly as written in the token file")]
    InvalidToken,
    /// The CA certificate given to [`QuorumClient::with_tls`] is not a usable PEM certificate.
    #[error("the CA certificate is not a valid PEM certificate")]
    InvalidCertificate,
    /// The cluster no longer knows this client's session (it was evicted to make room for
    /// newer ones, or closed after going unused for the cluster's idle limit). Nothing was applied by this request. Open a new session with
    /// [`QuorumClient::open_session`].
    #[error("the cluster no longer knows this client session; open a new one")]
    SessionExpired,
}

/// What an operation asks of the cluster.
#[derive(Debug, Clone)]
enum Op {
    Get(String),
    List {
        prefix: String,
        after: Option<String>,
        limit: usize,
    },
    /// The last is the time to live in milliseconds, if the key is to expire.
    Put(String, Vec<u8>, Option<u64>),
    Delete(String),
    AddMember {
        id: NodeId,
        addr: String,
    },
    RemoveMember(NodeId),
    OpenSession,
    Transaction(Transaction),
}

impl Op {
    /// Whether giving up on it half way leaves the outcome unknown.
    fn changes_state(&self) -> bool {
        !matches!(self, Op::Get(_) | Op::List { .. })
    }

    /// Whether a second copy, outside a session, could be answered as if the first had not gone
    /// through.
    fn has_checks(&self) -> bool {
        matches!(self, Op::Transaction(transaction) if !transaction.inner.checks.is_empty())
    }
}

/// Which session write a request is: the session's id and the write's number in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Numbered {
    client_id: u64,
    seq: u64,
}

/// The client's side of a session: the next number to give out and the writes that have
/// not had their answer yet. The lowest of those is sent with every write, so the cluster
/// can forget everything below it.
#[derive(Debug)]
struct Session {
    client_id: u64,
    next_seq: u64,
    unanswered: BTreeSet<u64>,
}

/// Holds a session write's number while it is in flight, and gives it up however the write
/// ends: answered, failed, or the caller dropped the future. Once given up, a stale copy of
/// the write that is still on its way can no longer be applied.
struct InFlight {
    session: Arc<Mutex<Option<Session>>>,
    numbered: Numbered,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let mut guard = self.session.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(session) = guard.as_mut() {
            if session.client_id == self.numbered.client_id {
                session.unanswered.remove(&self.numbered.seq);
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Output {
    Value(Option<Vec<u8>>),
    Page(ListPage),
    Applied,
    Members(Vec<NodeId>),
    Session(u64),
    /// The position of the check that did not hold.
    Conflict(usize),
}

/// An HTTP answer, before it is interpreted.
#[derive(Debug)]
struct Raw {
    status: u16,
    /// The answer to a read came from a node that is not the leader.
    from_follower: bool,
    retry_after: Option<Duration>,
    body: Vec<u8>,
}

/// What one answer means for the request that got it.
#[derive(Debug)]
enum Verdict {
    /// The request is done.
    Done(Output),
    /// This node is not the leader; the hint, if any, says who is.
    NotLeader { hint: Option<NodeId> },
    /// The node did not take the request and nothing was applied: try again later.
    Busy {
        retry_after: Option<Duration>,
        message: String,
    },
    /// The request may have taken effect.
    Unknown { message: String },
    /// The request can never succeed as sent.
    Fatal(ClientError),
    /// This answer is no use (garbage, a server error): try the next node.
    Skip { detail: String },
}

#[derive(Deserialize)]
struct ErrorBody {
    #[serde(default)]
    error: String,
    #[serde(default)]
    outcome_unknown: bool,
    #[serde(default)]
    leader_hint: Option<u32>,
    #[serde(default)]
    failed_check: Option<usize>,
}

#[derive(Deserialize)]
struct WriteBody {
    is_leader: bool,
    #[serde(default)]
    leader_hint: Option<u32>,
    #[serde(default)]
    members: Vec<NodeId>,
    #[serde(default)]
    client_id: Option<u64>,
}

#[derive(Deserialize)]
struct ListBody {
    answered: bool,
    #[serde(default)]
    keys: Vec<ListedKeyBody>,
    #[serde(default)]
    next: Option<String>,
    #[serde(default)]
    leader_hint: Option<u32>,
}

#[derive(Deserialize)]
struct ListedKeyBody {
    key: String,
    value_b64: String,
    #[serde(default)]
    expires_at_ms: Option<u64>,
}

/// What the answer to a listing means.
fn classify_page(body: &[u8]) -> Verdict {
    let not_understood = |e: String| Verdict::Skip {
        detail: format!("an answer that is not understood: {e}"),
    };
    let body = match serde_json::from_slice::<ListBody>(body) {
        Ok(body) => body,
        Err(e) => return not_understood(e.to_string()),
    };
    if !body.answered {
        return Verdict::NotLeader {
            hint: body.leader_hint,
        };
    }
    let entries: Result<Vec<KeyValue>, _> = body
        .keys
        .into_iter()
        .map(|entry| {
            base64::decode(&entry.value_b64).map(|value| KeyValue {
                key: entry.key,
                value,
                expires_at_ms: entry.expires_at_ms,
            })
        })
        .collect();
    match entries {
        Ok(entries) => Verdict::Done(Output::Page(ListPage {
            entries,
            next: body.next,
        })),
        Err(e) => not_understood(e.to_string()),
    }
}

#[derive(Deserialize)]
struct HealthBody {
    members: Vec<NodeId>,
}

fn status_text(raw: &Raw) -> String {
    match serde_json::from_slice::<ErrorBody>(&raw.body) {
        Ok(body) if !body.error.is_empty() => body.error,
        _ => format!("HTTP {}", raw.status),
    }
}

/// Decides what an answer means. Pure, so every rule is testable without a network.
fn classify(op: &Op, raw: &Raw) -> Verdict {
    let hint = |raw: &Raw| {
        serde_json::from_slice::<ErrorBody>(&raw.body)
            .ok()
            .and_then(|b| b.leader_hint)
    };
    match raw.status {
        200 => match op {
            Op::Get(_) => Verdict::Done(Output::Value(Some(raw.body.clone()))),
            Op::List { .. } => classify_page(&raw.body),
            _ => match serde_json::from_slice::<WriteBody>(&raw.body) {
                Ok(body) if body.is_leader => match op {
                    Op::AddMember { .. } | Op::RemoveMember(_) => {
                        Verdict::Done(Output::Members(body.members))
                    }
                    Op::OpenSession => match body.client_id {
                        Some(id) => Verdict::Done(Output::Session(id)),
                        None => Verdict::Skip {
                            detail: "a session was opened but its id is missing".into(),
                        },
                    },
                    _ => Verdict::Done(Output::Applied),
                },
                Ok(body) => Verdict::NotLeader {
                    hint: body.leader_hint,
                },
                Err(e) => Verdict::Skip {
                    detail: format!("an answer that is not understood: {e}"),
                },
            },
        },
        // A raw read of a key that does not exist, from the leader.
        404 if matches!(op, Op::Get(_)) && status_text(raw).starts_with("key not found") => {
            Verdict::Done(Output::Value(None))
        }
        // A raw read sent to a node that is not the leader.
        421 => Verdict::NotLeader {
            hint: hint(raw).map(|h| h as NodeId),
        },
        503 | 504 => match serde_json::from_slice::<ErrorBody>(&raw.body) {
            Ok(body) if body.outcome_unknown && op.changes_state() => Verdict::Unknown {
                message: body.error,
            },
            // Includes a read that timed out inside the cluster: reads change nothing.
            Ok(body) => Verdict::Busy {
                retry_after: raw.retry_after,
                message: body.error,
            },
            Err(_) => Verdict::Busy {
                retry_after: raw.retry_after,
                message: format!("HTTP {}", raw.status),
            },
        },
        409 if matches!(op, Op::Transaction(_)) => {
            match serde_json::from_slice::<ErrorBody>(&raw.body) {
                Ok(ErrorBody {
                    failed_check: Some(position),
                    ..
                }) => Verdict::Done(Output::Conflict(position)),
                _ => Verdict::Fatal(ClientError::Rejected {
                    status: raw.status,
                    message: status_text(raw),
                }),
            }
        }
        // The session is gone; every node shares that state, so no other node can help.
        410 => Verdict::Fatal(ClientError::SessionExpired),
        // 401 and 403: no node will accept this token for this request. Trying the next node
        // or the same one later cannot help, so it is not retried.
        400 | 401 | 403 | 404 | 405 | 409 | 413 | 415 | 422 | 429 => {
            Verdict::Fatal(ClientError::Rejected {
                status: raw.status,
                message: status_text(raw),
            })
        }
        other => Verdict::Skip {
            detail: format!("HTTP {other}"),
        },
    }
}

/// How long to pause before pass number `attempt + 1`: the initial pause doubled each
/// time, capped, raised to the cluster's `Retry-After` if it gave one (still capped),
/// then spread by up to 20% either way so many clients do not retry in step.
/// `jitter` is a number in 0..1 supplied by the caller (random in real use).
fn backoff_delay(
    config: &ClientConfig,
    attempt: u32,
    hint: Option<Duration>,
    jitter: f64,
) -> Duration {
    let exponential = config
        .initial_backoff
        .saturating_mul(2u32.saturating_pow(attempt.min(16)))
        .min(config.max_backoff);
    let base = hint
        .map_or(exponential, |h| exponential.max(h))
        .min(config.max_backoff);
    let spread = 0.8 + 0.4 * jitter.clamp(0.0, 1.0);
    base.mul_f64(spread)
}

/// A cheap, good-enough source of jitter: the sub-second part of the clock.
fn jitter() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    f64::from(nanos % 1000) / 1000.0
}

/// Why a request never produced an answer.
struct SendError {
    /// True if the connection could not even be made, so the request certainly was not
    /// processed. False once it was sent (for example it timed out waiting), when a
    /// write may have taken effect.
    connect_failed: bool,
    message: String,
}

pub struct QuorumClient {
    http: reqwest::Client,
    tracker: LeaderTracker,
    spreader: ReadSpreader,
    config: ClientConfig,
    token: Option<Secret>,
    /// `http`, or `https` after [`QuorumClient::with_tls`].
    scheme: &'static str,
    /// The client session, once [`QuorumClient::open_session`] has opened one.
    session: Arc<Mutex<Option<Session>>>,
}

/// The certificates in a PEM bundle, read and checked here before the platform's TLS library sees
/// them. On Windows that library crashes the whole process (an access violation) on some input
/// that is not a certificate, such as an empty or non-PEM file, instead of returning an error; so
/// the PEM is parsed in Rust and each certificate must at least be one complete DER sequence.
fn ca_certificates(pem: &[u8]) -> Result<Vec<reqwest::Certificate>, ClientError> {
    certificate_ders(pem)?
        .iter()
        .map(|der| reqwest::Certificate::from_der(der).map_err(|_| ClientError::InvalidCertificate))
        .collect()
}

/// The pure part of [`ca_certificates`]: the DER bytes of every certificate in the PEM, each
/// checked to be one complete DER sequence, and at least one of them.
fn certificate_ders(pem: &[u8]) -> Result<Vec<Vec<u8>>, ClientError> {
    use rustls_pki_types::{pem::PemObject, CertificateDer};
    let mut found = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        let der = item.map_err(|_| ClientError::InvalidCertificate)?;
        if !is_der_sequence(der.as_ref()) {
            return Err(ClientError::InvalidCertificate);
        }
        found.push(der.as_ref().to_vec());
    }
    if found.is_empty() {
        return Err(ClientError::InvalidCertificate);
    }
    Ok(found)
}

/// Whether `der` is one complete ASN.1 SEQUENCE (as every X.509 certificate is) and big enough to
/// hold a certificate. Only the outer framing is checked: it keeps junk away from the platform
/// library, it does not validate the certificate.
fn is_der_sequence(der: &[u8]) -> bool {
    const SMALLEST_CERTIFICATE: usize = 64;
    if der.len() < SMALLEST_CERTIFICATE || der[0] != 0x30 {
        return false;
    }
    let (header, length) = match der[1] {
        n if n < 0x80 => (2, usize::from(n)),
        0x81 => (3, usize::from(der[2])),
        0x82 => (4, usize::from(der[2]) << 8 | usize::from(der[3])),
        0x83 => (
            5,
            usize::from(der[2]) << 16 | usize::from(der[3]) << 8 | usize::from(der[4]),
        ),
        // Indefinite length, or a length that is not plausible for a certificate.
        _ => return false,
    };
    header + length == der.len()
}

/// An API token. Its `Debug` output hides it, so it cannot reach a log by accident.
#[derive(Clone)]
struct Secret(String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(..)")
    }
}

impl std::fmt::Debug for QuorumClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuorumClient")
            .field("config", &self.config)
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

impl QuorumClient {
    /// `nodes` maps each node's id to its metrics API address, e.g.
    /// `{1: "127.0.0.1:8001", 2: "127.0.0.1:8002", 3: "127.0.0.1:8003"}`.
    pub fn new(nodes: HashMap<NodeId, String>) -> Self {
        Self::with_config(nodes, ClientConfig::default())
    }

    pub fn with_config(nodes: HashMap<NodeId, String>, config: ClientConfig) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(config.unresponsive_after)
            .build()
            .expect("reqwest client builds with a static config");
        Self {
            http,
            spreader: ReadSpreader::new(&nodes),
            tracker: LeaderTracker::new(nodes),
            config,
            token: None,
            scheme: "http",
            session: Arc::new(Mutex::new(None)),
        }
    }

    /// Talks to the nodes over HTTPS (nodes started with `QUORUM_TLS_CERT_FILE` and
    /// `QUORUM_TLS_KEY_FILE`). The addresses stay `host:port`; the node's certificate must be
    /// valid for the host you give.
    ///
    /// `ca_pem` is the PEM certificate of the authority that signed the nodes' certificates, for a
    /// private CA (such as one made by the certificate generator); it is trusted in addition to
    /// the system's roots. `None` relies on the system's roots alone.
    ///
    /// Once on HTTPS the client also refuses to follow a redirect back to plain HTTP.
    pub fn with_tls(mut self, ca_pem: Option<&[u8]>) -> Result<Self, ClientError> {
        let mut builder = reqwest::Client::builder()
            .https_only(true)
            .connect_timeout(self.config.unresponsive_after);
        if let Some(pem) = ca_pem {
            for ca in ca_certificates(pem)? {
                builder = builder.add_root_certificate(ca);
            }
        }
        self.http = builder
            .build()
            .map_err(|_| ClientError::InvalidCertificate)?;
        self.scheme = "https";
        Ok(self)
    }

    /// Sends `token` as `Authorization: Bearer <token>` with every request, for a cluster
    /// whose nodes run with `QUORUM_TOKENS_FILE`. The role the token has in that file decides
    /// what the client may do; a request it may not make fails with
    /// [`ClientError::Rejected`] (401 or 403) and is not retried.
    ///
    /// A token is a password. Until the API speaks TLS it travels unencrypted, so use it only
    /// on a network you trust.
    pub fn with_token(mut self, token: impl Into<String>) -> Result<Self, ClientError> {
        let token = token.into();
        if token.is_empty() || !token.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
            return Err(ClientError::InvalidToken);
        }
        self.token = Some(Secret(token));
        Ok(self)
    }

    /// Adds the token, if there is one, marked sensitive so it stays out of debug output.
    fn authorize(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(Secret(token)) => request.bearer_auth(token),
            None => request,
        }
    }

    /// Reads a value as text. A value that is not valid UTF-8 is an error
    /// ([`ClientError::NotUtf8`]), never silently altered: use [`get_bytes`](Self::get_bytes).
    pub async fn get(&self, key: &str) -> Result<Option<String>, ClientError> {
        match self.get_bytes(key).await? {
            None => Ok(None),
            Some(bytes) => String::from_utf8(bytes)
                .map(Some)
                .map_err(|_| ClientError::NotUtf8),
        }
    }

    /// Reads a value exactly as it was written: any bytes at all. `None` means the key
    /// does not exist.
    pub async fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, ClientError> {
        check_key(key)?;
        match self.read(Op::Get(key.to_string())).await? {
            Output::Value(value) => Ok(value),
            _ => unreachable!("a read answers with a value"),
        }
    }

    async fn read(&self, op: Op) -> Result<Output, ClientError> {
        if self.config.read_from_any_node {
            if let Some(output) = self.read_from_next_node(&op).await {
                return Ok(output);
            }
        }
        self.execute(op, None).await
    }

    /// All the keys that start with `prefix`, with their values, in byte order. An empty prefix
    /// means every key.
    ///
    /// They are read a page at a time, and all of them are held in memory: for many keys use
    /// [`list_page`](Self::list_page). Each page shows one moment, but writes may come between
    /// two pages, so a longer list can mix older and newer values.
    pub async fn list(&self, prefix: &str) -> Result<Vec<KeyValue>, ClientError> {
        let (mut entries, mut after) = (Vec::new(), None);
        loop {
            let page = self.list_page(prefix, after.as_deref(), PAGE_KEYS).await?;
            entries.extend(page.entries);
            after = page.next;
            if after.is_none() {
                return Ok(entries);
            }
        }
    }

    /// One page of the keys that start with `prefix`: at most `limit` (1 to 1000) that come after
    /// the key `after`, which is the [`next`](ListPage::next) of the page before. A page of large
    /// values holds fewer keys than `limit`; only `next` says whether there are more.
    pub async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage, ClientError> {
        let op = Op::List {
            prefix: prefix.to_string(),
            after: after.map(str::to_string),
            limit,
        };
        match self.read(op).await? {
            Output::Page(page) => Ok(page),
            _ => unreachable!("a listing answers with a page"),
        }
    }

    pub async fn put(&self, key: &str, value: &str) -> Result<(), ClientError> {
        self.put_bytes(key, value.as_bytes()).await
    }

    /// Writes any bytes. Returns once the write is committed on a majority.
    pub async fn put_bytes(&self, key: &str, value: impl AsRef<[u8]>) -> Result<(), ClientError> {
        check_key(key)?;
        self.write(Op::Put(key.to_string(), value.as_ref().to_vec(), None))
            .await
            .map(|_| ())
    }

    /// Writes a value that is deleted by itself after `ttl` (one second to ten years), unless the
    /// key is written again before: with a new time, or with `put` to keep it.
    ///
    /// The cluster removes it soon after that time, normally within a fraction of a second, and
    /// later if it has no leader just then. The time is measured by the leader's clock, so
    /// after a change of leader it is off by as much as the two clocks differ.
    pub async fn put_expiring(
        &self,
        key: &str,
        value: impl AsRef<[u8]>,
        ttl: Duration,
    ) -> Result<(), ClientError> {
        check_key(key)?;
        let ttl_ms = whole_ms(ttl);
        check_ttl(ttl_ms)?;
        let op = Op::Put(key.to_string(), value.as_ref().to_vec(), Some(ttl_ms));
        self.write(op).await.map(|_| ())
    }

    pub async fn delete(&self, key: &str) -> Result<(), ClientError> {
        check_key(key)?;
        self.write(Op::Delete(key.to_string())).await.map(|_| ())
    }

    /// Makes all the writes of a transaction, or none if one of its checks does not hold.
    ///
    /// Use a session ([`open_session`](Self::open_session)) for transactions with checks. Without
    /// one, a lost answer leaves the outcome unknown ([`ClientError::OutcomeUnknown`]); in a
    /// session the client asks again and gets the answer the first copy had.
    pub async fn commit(&self, transaction: Transaction) -> Result<Committed, ClientError> {
        transaction
            .inner
            .validate()
            .map_err(|e| ClientError::InvalidTransaction(e.to_string()))?;
        for ttl_ms in transaction.ttls.values() {
            check_ttl(*ttl_ms)?;
        }
        let keys: Vec<String> = transaction
            .inner
            .checks
            .iter()
            .map(|c| c.key.clone())
            .collect();
        match self.write(Op::Transaction(transaction)).await? {
            Output::Conflict(position) => Ok(Committed::Conflict {
                key: keys.get(position).cloned().unwrap_or_default(),
            }),
            _ => Ok(Committed::Yes),
        }
    }

    /// Sets a key only if it still holds `expected` (`None`: only if it does not exist). Returns
    /// whether it did; `false` means that nothing was written. See [`commit`](Self::commit) for
    /// what a session adds.
    pub async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<bool, ClientError> {
        check_key(key)?;
        let transaction = match expected {
            Some(expected) => Transaction::new().if_value(key, expected),
            None => Transaction::new().if_absent(key),
        };
        Ok(self.commit(transaction.put(key, value)).await? == Committed::Yes)
    }

    /// Opens a client session and returns its id. From then on every `put`, `delete` and
    /// `commit` is numbered, so a write whose outcome is unknown (a lost answer, a leader that crashed
    /// mid-write) is resent and the cluster applies it once, never twice: a retry can no
    /// longer put an old value back on top of a newer one.
    ///
    /// One session is enough for a client, however many writes it has in flight. Calling
    /// this again replaces the session. The cluster keeps a bounded number of sessions and
    /// evicts the one used least recently, and closes sessions left unused for longer than its
    /// idle limit, if it has one; a write in an evicted or closed session fails with
    /// [`ClientError::SessionExpired`], after which open a new one.
    pub async fn open_session(&self) -> Result<u64, ClientError> {
        match self.execute(Op::OpenSession, None).await? {
            Output::Session(id) => {
                *self.lock_session() = Some(Session {
                    client_id: id,
                    next_seq: 1,
                    unanswered: BTreeSet::new(),
                });
                Ok(id)
            }
            _ => unreachable!("opening a session answers with its id"),
        }
    }

    /// The id of the open session, if there is one.
    pub fn session_id(&self) -> Option<u64> {
        self.lock_session().as_ref().map(|s| s.client_id)
    }

    fn lock_session(&self) -> std::sync::MutexGuard<'_, Option<Session>> {
        self.session.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Runs a key-value write, numbered in the session if one is open.
    async fn write(&self, op: Op) -> Result<Output, ClientError> {
        let in_flight = {
            let mut guard = self.lock_session();
            guard.as_mut().map(|session| {
                let numbered = Numbered {
                    client_id: session.client_id,
                    seq: session.next_seq,
                };
                session.next_seq += 1;
                session.unanswered.insert(numbered.seq);
                InFlight {
                    session: self.session.clone(),
                    numbered,
                }
            })
        };
        let result = self
            .execute(op, in_flight.as_ref().map(|f| f.numbered))
            .await;
        drop(in_flight);
        result
    }

    /// The lowest write number in the session still waiting for its answer, for a write
    /// that is itself still waiting (so the answer is never above its own number).
    fn first_unanswered(&self, numbered: Numbered) -> u64 {
        match self.lock_session().as_ref() {
            Some(session) if session.client_id == numbered.client_id => session
                .unanswered
                .first()
                .copied()
                .unwrap_or(numbered.seq)
                .min(numbered.seq),
            _ => numbered.seq,
        }
    }

    /// Adds a node to the cluster and returns the members once it has taken effect.
    /// The new node must already be running with `QUORUM_JOIN=true`. This can take a
    /// while: the node is brought up to date first.
    pub async fn add_member(&self, id: NodeId, addr: &str) -> Result<Vec<NodeId>, ClientError> {
        match self
            .execute(
                Op::AddMember {
                    id,
                    addr: addr.to_string(),
                },
                None,
            )
            .await?
        {
            Output::Members(members) => Ok(members),
            _ => unreachable!("a membership change answers with the members"),
        }
    }

    /// Removes a node from the cluster and returns the members once it has taken effect.
    pub async fn remove_member(&self, id: NodeId) -> Result<Vec<NodeId>, ClientError> {
        match self.execute(Op::RemoveMember(id), None).await? {
            Output::Members(members) => Ok(members),
            _ => unreachable!("a membership change answers with the members"),
        }
    }

    /// The members according to the first node that answers. Useful to find out what
    /// became of a membership change whose outcome was unknown.
    pub async fn members(&self) -> Result<Vec<NodeId>, ClientError> {
        let mut detail = String::new();
        for (id, addr) in self.candidate_order() {
            let url = match Url::parse(&format!("{}://{addr}/health", self.scheme)) {
                Ok(url) => url,
                Err(e) => {
                    detail = format!("node {id}: bad address: {e}");
                    continue;
                }
            };
            match self
                .authorize(self.http.get(url))
                .timeout(self.config.request_timeout)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => match resp.json::<HealthBody>().await {
                    Ok(body) => return Ok(body.members),
                    Err(e) => detail = format!("node {id}: {e}"),
                },
                Ok(resp) => detail = format!("node {id}: HTTP {}", resp.status().as_u16()),
                Err(e) => detail = format!("node {id}: {e}"),
            }
        }
        Err(ClientError::NoLeaderReachable { detail })
    }

    /// Sends a read to the node whose turn it is. `None` if that gave no answer, whatever the
    /// reason: the ordinary way, to the leader and with retries, then finds the answer or the
    /// error to report.
    async fn read_from_next_node(&self, op: &Op) -> Option<Output> {
        let (id, addr) = self.spreader.pick(Instant::now())?;
        if let Ok(raw) = self.send(op, &addr, None).await {
            if let Verdict::Done(output) = classify(op, &raw) {
                return Some(output);
            }
        }
        self.spreader.rest(id, Instant::now());
        None
    }

    /// Runs one operation against the cluster, following redirects and retrying what is
    /// safe to retry, until it is done or it is clear that it cannot be.
    ///
    /// `numbered` is set for a write made in a client session.
    async fn execute(&self, op: Op, numbered: Option<Numbered>) -> Result<Output, ClientError> {
        let mut last_detail = String::from("no node was tried");
        let mut last_busy: Option<String> = None;
        // A numbered write is applied at most once however often it is sent. Opening a
        // session twice only leaves an unused session behind, which the cluster evicts.
        let resend_unknown = numbered.is_some()
            || matches!(op, Op::OpenSession)
            || (self.config.retry_unknown_writes && !op.has_checks());
        // Set once some copy of the request may have taken effect: from then on, running
        // out of retries means "unknown", never "nothing was applied".
        let mut maybe_applied: Option<String> = None;

        for attempt in 0..self.config.max_attempts.max(1) {
            let mut wait_hint: Option<Duration> = None;
            last_busy = None;

            for (node_id, addr) in self.candidate_order() {
                let raw = match self.send(&op, &addr, numbered).await {
                    Ok(raw) => raw,
                    Err(e) if e.connect_failed || !op.changes_state() => {
                        self.tracker.record_silent(node_id);
                        // The request never reached the node, or it only reads: the next
                        // node is the right thing to try.
                        last_detail = format!("node {node_id}: {}", e.message);
                        continue;
                    }
                    Err(e) => {
                        // Sent, but no answer: a write may have taken effect.
                        self.tracker.record_silent(node_id);
                        let message =
                            format!("node {node_id} did not answer in time: {}", e.message);
                        if resend_unknown {
                            last_detail = message.clone();
                            maybe_applied = Some(message);
                            continue;
                        }
                        return Err(ClientError::OutcomeUnknown { message });
                    }
                };

                match classify(&op, &raw) {
                    Verdict::Done(output) => {
                        if !raw.from_follower {
                            self.tracker.record_confirmed_leader(node_id);
                        }
                        return Ok(output);
                    }
                    Verdict::NotLeader { hint } => {
                        self.tracker.record_not_leader(hint.map(|h| h as NodeId));
                    }
                    Verdict::Busy {
                        retry_after,
                        message,
                    } => {
                        wait_hint = wait_hint.max(retry_after);
                        last_busy = Some(message);
                    }
                    Verdict::Unknown { message } => {
                        if resend_unknown {
                            last_detail = message.clone();
                            maybe_applied = Some(message);
                            continue;
                        }
                        return Err(ClientError::OutcomeUnknown { message });
                    }
                    Verdict::Fatal(ClientError::SessionExpired) if maybe_applied.is_some() => {
                        // An earlier copy may have been applied, and the session that would
                        // have recognised it is gone.
                        return Err(ClientError::OutcomeUnknown {
                            message: format!(
                                "{}; the session expired before a retry could settle it",
                                maybe_applied.unwrap_or_default()
                            ),
                        });
                    }
                    Verdict::Fatal(error) => return Err(error),
                    Verdict::Skip { detail } => last_detail = format!("node {node_id}: {detail}"),
                }
            }

            if attempt + 1 < self.config.max_attempts {
                tokio::time::sleep(backoff_delay(&self.config, attempt, wait_hint, jitter())).await;
            }
        }

        if let Some(message) = maybe_applied {
            return Err(ClientError::OutcomeUnknown {
                message: format!("{message}; no retry got an answer"),
            });
        }
        match last_busy {
            Some(message) => Err(ClientError::Unavailable { message }),
            None => Err(ClientError::NoLeaderReachable {
                detail: last_detail,
            }),
        }
    }

    async fn send(
        &self,
        op: &Op,
        addr: &str,
        numbered: Option<Numbered>,
    ) -> Result<Raw, SendError> {
        let fail = |message: String| SendError {
            connect_failed: false,
            message,
        };
        let mut url = Url::parse(&format!("{}://{addr}", self.scheme))
            .map_err(|e| fail(format!("bad node address {addr:?}: {e}")))?;
        // `extend` percent-encodes each segment, so a key can hold `/`, `?`, `#`, `%`
        // or any text without changing which key is addressed.
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| fail(format!("bad node address {addr:?}")))?;
            match op {
                Op::Get(key) | Op::Put(key, ..) | Op::Delete(key) => {
                    segments.extend(["kv", key.as_str()]);
                }
                Op::List { .. } => {
                    segments.extend(["kv"]);
                }
                Op::AddMember { .. } => {
                    segments.extend(["admin", "members"]);
                }
                Op::RemoveMember(id) => {
                    segments.extend(["admin", "members", &id.to_string()]);
                }
                Op::OpenSession => {
                    segments.extend(["sessions"]);
                }
                Op::Transaction(_) => {
                    segments.extend(["transactions"]);
                }
            }
        }

        if let Op::List {
            prefix,
            after,
            limit,
        } = op
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("prefix", prefix);
            query.append_pair("limit", &limit.to_string());
            if let Some(after) = after {
                query.append_pair("after", after);
            }
        }

        let timeout = match op {
            Op::AddMember { .. } | Op::RemoveMember(_) => self.config.request_timeout * 10,
            _ => self.config.request_timeout,
        };
        let request = match op {
            Op::Get(_) => self.http.get(url).header(ACCEPT, RAW),
            Op::List { .. } => self.http.get(url),
            Op::Put(_, value, ttl_ms) => {
                let request = self.http.put(url).header(CONTENT_TYPE, RAW);
                let request = match ttl_ms {
                    Some(ttl_ms) => request.header(TTL_HEADER, *ttl_ms),
                    None => request,
                };
                request.body(value.clone())
            }
            Op::Delete(_) => self.http.delete(url),
            Op::AddMember { id, addr } => self
                .http
                .post(url)
                .json(&serde_json::json!({ "id": id, "addr": addr })),
            Op::RemoveMember(_) => self.http.delete(url),
            Op::OpenSession => self.http.post(url),
            Op::Transaction(transaction) => self.http.post(url).json(&transaction.to_json()),
        };
        let request = match numbered {
            None => request,
            Some(numbered) => request
                .header(CLIENT_ID_HEADER, numbered.client_id)
                .header(SEQ_HEADER, numbered.seq)
                .header(FIRST_UNANSWERED_HEADER, self.first_unanswered(numbered)),
        };

        let answer = self.authorize(request).timeout(timeout).send();
        let response = tokio::select! {
            answer = answer => answer.map_err(|e| SendError {
                connect_failed: e.is_connect(),
                message: e.to_string(),
            })?,
            _ = self.gone(addr) => return Err(fail("the node cannot be reached any more".into())),
        };
        let status = response.status().as_u16();
        let from_follower = response
            .headers()
            .get(ANSWERED_BY_HEADER)
            .is_some_and(|v| v == "follower");
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let body = response.bytes().await.map_err(|e| SendError {
            connect_failed: false,
            message: format!("the answer was cut short: {e}"),
        })?;
        Ok(Raw {
            status,
            from_follower,
            retry_after,
            body: body.to_vec(),
        })
    }

    /// Returns once the node at `addr` no longer answers at all; as long as it does, never.
    async fn gone(&self, addr: &str) {
        let limit = self.config.unresponsive_after;
        let url = format!("{}://{addr}/health", self.scheme);
        // Most answers are here long before the first question is due.
        let mut pause = limit / 4;
        loop {
            tokio::time::sleep(pause).await;
            // Any answer will do, also a refusal.
            let asked = self.authorize(self.http.get(&url)).timeout(limit * 3 / 4);
            if asked.send().await.is_err() {
                return;
            }
            pause = limit;
        }
    }

    /// Current best guess first (if any), then every other node as fallback -
    /// so a wrong guess costs at most one wasted round-trip before the client
    /// finds the real leader.
    fn candidate_order(&self) -> Vec<(NodeId, String)> {
        let mut order = Vec::with_capacity(self.tracker.node_count());
        let guess = self.tracker.best_guess();
        if let Some((id, addr)) = &guess {
            order.push((*id, addr.clone()));
        }
        order.extend(self.tracker.fallback_order(guess.map(|(id, _)| id)));
        order
    }
}

/// A duration in milliseconds, for the server to judge if it is too long to count.
fn whole_ms(ttl: Duration) -> u64 {
    u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX)
}

fn check_ttl(ttl_ms: u64) -> Result<(), ClientError> {
    storage::validate_ttl_ms(ttl_ms).map_err(|e| ClientError::InvalidTtl(e.to_string()))
}

fn check_key(key: &str) -> Result<(), ClientError> {
    storage::validate_key(key).map_err(|e| ClientError::InvalidKey(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(status: u16, body: &str) -> Raw {
        Raw {
            status,
            from_follower: false,
            retry_after: None,
            body: body.as_bytes().to_vec(),
        }
    }

    fn get() -> Op {
        Op::Get("k".into())
    }

    fn put() -> Op {
        Op::Put("k".into(), b"v".to_vec(), None)
    }

    #[test]
    fn a_successful_write_from_the_leader_is_done() {
        let verdict = classify(
            &put(),
            &raw(
                200,
                r#"{"is_leader":true,"applied":true,"leader_hint":null}"#,
            ),
        );
        assert!(matches!(verdict, Verdict::Done(Output::Applied)));
    }

    #[test]
    fn a_write_answered_by_a_follower_follows_the_hint() {
        let verdict = classify(
            &put(),
            &raw(
                200,
                r#"{"is_leader":false,"applied":false,"leader_hint":3}"#,
            ),
        );
        assert!(matches!(verdict, Verdict::NotLeader { hint: Some(3) }));
        let verdict = classify(
            &put(),
            &raw(
                200,
                r#"{"is_leader":false,"applied":false,"leader_hint":null}"#,
            ),
        );
        assert!(matches!(verdict, Verdict::NotLeader { hint: None }));
    }

    #[test]
    fn a_raw_read_returns_the_body_untouched() {
        let verdict = classify(
            &get(),
            &Raw {
                status: 200,
                from_follower: false,
                retry_after: None,
                body: vec![0, 255, 7],
            },
        );
        assert!(matches!(verdict, Verdict::Done(Output::Value(Some(v))) if v == vec![0, 255, 7]));
    }

    #[test]
    fn a_missing_key_is_none_but_only_when_the_leader_says_so() {
        let ok = classify(
            &get(),
            &raw(404, r#"{"error":"key not found","outcome_unknown":false}"#),
        );
        assert!(matches!(ok, Verdict::Done(Output::Value(None))));
        // Some other 404 (a proxy, a wrong path) is not "the key does not exist".
        let other = classify(&get(), &raw(404, "<html>not found</html>"));
        assert!(matches!(
            other,
            Verdict::Fatal(ClientError::Rejected { status: 404, .. })
        ));
    }

    #[test]
    fn a_raw_read_on_a_follower_follows_the_hint() {
        let verdict = classify(
            &get(),
            &raw(421, r#"{"error":"x","is_leader":false,"leader_hint":2}"#),
        );
        assert!(matches!(verdict, Verdict::NotLeader { hint: Some(2) }));
    }

    #[test]
    fn an_overloaded_node_is_busy_and_nothing_was_applied() {
        let mut answer = raw(503, r#"{"error":"overloaded","outcome_unknown":false}"#);
        answer.retry_after = Some(Duration::from_secs(1));
        match classify(&put(), &answer) {
            Verdict::Busy { retry_after, .. } => {
                assert_eq!(retry_after, Some(Duration::from_secs(1)))
            }
            other => panic!("expected Busy, got {other:?}"),
        }
    }

    #[test]
    fn a_write_with_an_unknown_outcome_is_never_treated_as_busy() {
        for status in [503, 504] {
            let verdict = classify(
                &put(),
                &raw(
                    status,
                    r#"{"error":"lost leadership","outcome_unknown":true}"#,
                ),
            );
            assert!(matches!(verdict, Verdict::Unknown { .. }), "{status}");
        }
        // The same for a delete and for a membership change.
        let body = raw(504, r#"{"error":"timed out","outcome_unknown":true}"#);
        assert!(matches!(
            classify(&Op::Delete("k".into()), &body),
            Verdict::Unknown { .. }
        ));
        assert!(matches!(
            classify(&Op::RemoveMember(2), &body),
            Verdict::Unknown { .. }
        ));
    }

    #[test]
    fn a_read_that_timed_out_inside_the_cluster_is_just_busy() {
        let verdict = classify(
            &get(),
            &raw(504, r#"{"error":"timed out","outcome_unknown":false}"#),
        );
        assert!(matches!(verdict, Verdict::Busy { .. }));
    }

    #[test]
    fn a_503_with_no_readable_body_is_busy_not_unknown() {
        let verdict = classify(&put(), &raw(503, "Service Unavailable"));
        assert!(
            matches!(verdict, Verdict::Busy { .. }),
            "a proxy's error page says nothing about the write"
        );
    }

    #[test]
    fn requests_that_can_never_succeed_are_fatal_with_the_servers_reason() {
        for status in [400, 409, 413, 415] {
            match classify(
                &put(),
                &raw(status, r#"{"error":"the reason","outcome_unknown":false}"#),
            ) {
                Verdict::Fatal(ClientError::Rejected { status: s, message }) => {
                    assert_eq!((s, message.as_str()), (status, "the reason"));
                }
                other => panic!("{status}: expected Fatal, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_membership_change_answers_with_the_members() {
        let body = raw(
            200,
            r#"{"is_leader":true,"applied":true,"leader_hint":null,"members":[1,2,3,4]}"#,
        );
        assert!(matches!(
            classify(&Op::AddMember { id: 4, addr: "x:1".into() }, &body),
            Verdict::Done(Output::Members(m)) if m == vec![1, 2, 3, 4]
        ));
    }

    #[test]
    fn other_server_errors_and_garbage_just_try_the_next_node() {
        assert!(matches!(
            classify(&put(), &raw(500, "boom")),
            Verdict::Skip { .. }
        ));
        assert!(matches!(
            classify(&put(), &raw(502, "")),
            Verdict::Skip { .. }
        ));
        assert!(matches!(
            classify(&put(), &raw(200, "not json")),
            Verdict::Skip { .. }
        ));
    }

    fn config() -> ClientConfig {
        ClientConfig {
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(1000),
            ..ClientConfig::default()
        }
    }

    #[test]
    fn a_missing_or_weak_token_is_rejected_for_good_and_never_retried() {
        for status in [401, 403] {
            let body = r#"{"error":"missing or invalid API token","outcome_unknown":false}"#;
            for op in [
                get(),
                Op::Put("k".into(), vec![1], None),
                Op::RemoveMember(2),
            ] {
                match classify(&op, &raw(status, body)) {
                    Verdict::Fatal(ClientError::Rejected { status: s, message }) => {
                        assert_eq!(s, status);
                        assert_eq!(message, "missing or invalid API token");
                    }
                    other => panic!("{status} on {op:?} classified as {other:?}"),
                }
            }
        }
    }

    #[test]
    fn a_ca_certificate_that_is_not_pem_is_refused_without_reaching_the_platform_library() {
        let nodes: HashMap<NodeId, String> = HashMap::from([(1, "127.0.0.1:1".to_string())]);
        for bad in [
            &b""[..],
            b"not a certificate",
            b"\n\n",
            // PEM markers around something far too small to be a certificate.
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
            // A private key is PEM too, but not a certificate.
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        ] {
            let result = QuorumClient::new(nodes.clone()).with_tls(Some(bad));
            assert!(
                matches!(result, Err(ClientError::InvalidCertificate)),
                "{bad:?} must be refused"
            );
        }
        // No private CA is fine: the system's roots are used.
        assert!(QuorumClient::new(nodes).with_tls(None).is_ok());
    }

    /// `len` bytes that start like a DER sequence of the right total length.
    fn framed(total: usize) -> Vec<u8> {
        let mut der = vec![0x30];
        match total - 2 {
            n if n < 0x80 => der.push(n as u8),
            n if n - 1 < 0x100 => der.extend([0x81, (n - 1) as u8]),
            n => der.extend([0x82, ((n - 2) >> 8) as u8, (n - 2) as u8]),
        }
        der.resize(total, 0);
        der
    }

    /// `der` as a PEM block with the given label.
    fn pem(label: &str, der: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut body = String::new();
        for chunk in der.chunks(3) {
            let n =
                chunk.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - chunk.len()));
            for k in 0..4 {
                body.push(if k <= chunk.len() {
                    ALPHABET[(n >> (18 - 6 * k) & 63) as usize] as char
                } else {
                    '='
                });
            }
        }
        let lines: Vec<&str> = body
            .as_bytes()
            .chunks(64)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect();
        format!(
            "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
            lines.join("\n")
        )
    }

    #[test]
    fn the_pure_part_keeps_certificates_and_refuses_everything_else() {
        let one = framed(100);
        let two = framed(300);
        // One certificate, and two in one file (a bundle), with a key in between that is ignored.
        let found = certificate_ders(pem("CERTIFICATE", &one).as_bytes()).unwrap();
        assert_eq!(found, vec![one.clone()]);
        let bundle = format!(
            "{}{}{}",
            pem("CERTIFICATE", &one),
            pem("PRIVATE KEY", &framed(90)),
            pem("CERTIFICATE", &two)
        );
        assert_eq!(certificate_ders(bundle.as_bytes()).unwrap(), vec![one, two]);

        // A certificate that is not one complete sequence is refused, and so is the whole file.
        let mut wrong_tag = framed(100);
        wrong_tag[0] = 0x31;
        let mut truncated = framed(200);
        truncated.pop();
        for bad in [
            pem("CERTIFICATE", &wrong_tag),
            pem("CERTIFICATE", &truncated),
            pem("CERTIFICATE", &[0x30, 0x01, 0x00]),
            format!(
                "{}{}",
                pem("CERTIFICATE", &framed(100)),
                pem("CERTIFICATE", &wrong_tag)
            ),
            // A good certificate followed by a block whose body is not base64: refused, not skipped.
            format!(
                "{}-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
                pem("CERTIFICATE", &framed(100))
            ),
        ] {
            assert!(
                matches!(
                    certificate_ders(bad.as_bytes()),
                    Err(ClientError::InvalidCertificate)
                ),
                "{bad}"
            );
        }
        // Nothing usable in the file at all.
        for none in ["", "plain text", &pem("PRIVATE KEY", &framed(100))] {
            assert!(
                matches!(
                    certificate_ders(none.as_bytes()),
                    Err(ClientError::InvalidCertificate)
                ),
                "{none:?}"
            );
        }
    }

    #[test]
    fn only_a_complete_der_sequence_of_certificate_size_passes_the_framing_check() {
        // Short form (length under 128), then the long forms.
        for total in [64, 100, 127, 130, 200, 300, 4000] {
            let der = framed(total);
            assert_eq!(der.len(), total);
            assert!(is_der_sequence(&der), "{total} bytes should be accepted");
        }
        // Too small to be a certificate, however well framed.
        assert!(!is_der_sequence(&framed(63)));
        assert!(!is_der_sequence(&[]));
        // Cut short, or with extra bytes after the sequence.
        let mut der = framed(300);
        assert!(!is_der_sequence(&der[..299]));
        der.push(0);
        assert!(!is_der_sequence(&der));
        // Not a sequence at all.
        let mut der = framed(200);
        der[0] = 0x31;
        assert!(!is_der_sequence(&der));
        // Indefinite length (0x80) and lengths of four or more bytes.
        let mut der = framed(200);
        der[1] = 0x80;
        assert!(!is_der_sequence(&der));
        let mut der = vec![0x30, 0x84, 0, 0, 0, 80];
        der.resize(86, 0);
        assert!(!is_der_sequence(&der));
    }

    #[test]
    fn a_token_is_checked_before_it_is_stored_and_never_shown() {
        let nodes: HashMap<NodeId, String> = HashMap::from([(1, "127.0.0.1:1".to_string())]);
        for bad in [
            "",
            "has space",
            "tab\there",
            "caf\u{e9}-token-0123456789",
            "new\nline",
        ] {
            let result = QuorumClient::new(nodes.clone()).with_token(bad);
            assert!(
                matches!(result, Err(ClientError::InvalidToken)),
                "{bad:?} must be refused"
            );
        }
        let secret = "s3cr3t-token-0123456789abcdef";
        let client = QuorumClient::new(nodes).with_token(secret).unwrap();
        let shown = format!("{client:?}");
        assert!(!shown.contains(secret), "{shown}");
        assert!(shown.contains("Secret(..)"), "{shown}");
    }

    #[test]
    fn backoff_doubles_up_to_the_cap() {
        let delays: Vec<u128> = (0..6)
            .map(|a| backoff_delay(&config(), a, None, 0.5).as_millis())
            .collect();
        assert_eq!(delays, vec![100, 200, 400, 800, 1000, 1000]);
    }

    #[test]
    fn the_clusters_retry_after_is_honoured_but_capped() {
        let wait = |hint| backoff_delay(&config(), 0, Some(hint), 0.5).as_millis();
        assert_eq!(
            wait(Duration::from_millis(600)),
            600,
            "longer than the doubling would give"
        );
        assert_eq!(
            wait(Duration::from_millis(10)),
            100,
            "never shorter than the doubling"
        );
        assert_eq!(
            wait(Duration::from_secs(30)),
            1000,
            "never longer than the cap"
        );
    }

    #[test]
    fn jitter_spreads_the_delay_by_a_fifth_either_way() {
        let at = |j| backoff_delay(&config(), 1, None, j).as_millis();
        assert_eq!((at(0.0), at(0.5), at(1.0)), (160, 200, 240));
    }

    #[test]
    fn a_huge_attempt_number_cannot_overflow() {
        let _ = backoff_delay(&config(), u32::MAX, None, 0.5);
    }

    #[test]
    fn bad_keys_are_rejected_before_anything_is_sent() {
        assert!(matches!(check_key(""), Err(ClientError::InvalidKey(_))));
        assert!(matches!(check_key("a\0b"), Err(ClientError::InvalidKey(_))));
        assert!(matches!(
            check_key(&"k".repeat(600)),
            Err(ClientError::InvalidKey(_))
        ));
        assert!(check_key("fine key/with?odd#chars%").is_ok());
    }

    #[test]
    fn a_duplicate_answer_is_a_done_write() {
        let body = r#"{"is_leader":true,"applied":true,"leader_hint":null,"duplicate":true}"#;
        assert!(matches!(
            classify(&put(), &raw(200, body)),
            Verdict::Done(Output::Applied)
        ));
    }

    #[test]
    fn opening_a_session_answers_with_its_id() {
        let body = r#"{"is_leader":true,"applied":true,"leader_hint":null,"client_id":42}"#;
        assert!(matches!(
            classify(&Op::OpenSession, &raw(200, body)),
            Verdict::Done(Output::Session(42))
        ));
        assert!(matches!(
            classify(&Op::OpenSession, &raw(200, APPLIED_BODY)),
            Verdict::Skip { .. }
        ));
    }

    const APPLIED_BODY: &str = r#"{"is_leader":true,"applied":true,"leader_hint":null}"#;

    #[test]
    fn an_expired_session_and_a_full_one_are_not_retried() {
        assert!(matches!(
            classify(
                &put(),
                &raw(410, r#"{"error":"gone","outcome_unknown":false}"#)
            ),
            Verdict::Fatal(ClientError::SessionExpired)
        ));
        assert!(matches!(
            classify(
                &put(),
                &raw(429, r#"{"error":"full","outcome_unknown":false}"#)
            ),
            Verdict::Fatal(ClientError::Rejected { status: 429, .. })
        ));
    }

    fn session(client_id: u64, unanswered: &[u64]) -> QuorumClient {
        let client = QuorumClient::new(HashMap::new());
        *client.lock_session() = Some(Session {
            client_id,
            next_seq: 100,
            unanswered: unanswered.iter().copied().collect(),
        });
        client
    }

    #[test]
    fn first_unanswered_is_the_lowest_write_still_waiting() {
        let client = session(7, &[3, 5, 9]);
        let first = |seq| client.first_unanswered(Numbered { client_id: 7, seq });
        assert_eq!(first(9), 3);
        // Never above the write's own number.
        assert_eq!(first(2), 2);
        // A write from a session that has since been replaced vouches only for itself.
        assert_eq!(
            client.first_unanswered(Numbered {
                client_id: 1,
                seq: 4
            }),
            4
        );
    }

    #[test]
    fn a_write_gives_up_its_number_however_it_ends() {
        let client = session(7, &[]);
        let numbered = Numbered {
            client_id: 7,
            seq: 1,
        };
        client.lock_session().as_mut().unwrap().unanswered.insert(1);
        drop(InFlight {
            session: client.session.clone(),
            numbered,
        });
        assert!(client
            .lock_session()
            .as_ref()
            .unwrap()
            .unanswered
            .is_empty());
    }
}
