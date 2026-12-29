use crate::auth::{Auth, Decision};
use crate::backup_stream;
use crate::cluster::{
    AdminResult, BackupReply, ClientAdmin, ClientBackup, ClientCommand, ClientCommandResult,
    ClientQuery, ClusterHandle, ClusterSnapshot, MembershipChange, QueryResult, Read,
};
use crate::errors::AppError;
use crate::metrics::HttpMetrics;
use crate::tls_reload::CertificateStatus;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, MatchedPath, Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use storage::{
    base64, Check, Command, Expected, Listing, Page, Transaction, Write, MAX_TRANSACTION_OPERATIONS,
};
use tokio::sync::{mpsc, oneshot, watch};

/// How many times longer than an ordinary request a membership change may take.
const ADMIN_TIMEOUT_FACTOR: u32 = 10;

#[derive(Clone)]
pub struct AppState {
    pub command_tx: mpsc::Sender<ClientCommand>,
    pub query_tx: mpsc::Sender<ClientQuery>,
    pub admin_tx: mpsc::Sender<ClientAdmin>,
    pub backup_tx: mpsc::Sender<ClientBackup>,
    pub snapshot_rx: watch::Receiver<ClusterSnapshot>,
    /// Upper bound on how long one request waits for the cluster to answer.
    pub request_timeout: Duration,
    /// Upper bound for a membership change. Longer than `request_timeout`: adding
    /// a node includes copying it the whole log before it is admitted.
    pub admin_timeout: Duration,
    /// Largest value, in bytes, a write may carry.
    pub max_value_bytes: usize,
    /// What the HTTP layer has seen, for `/metrics`.
    pub http_metrics: Arc<HttpMetrics>,
    /// Who may call what. Off by default (see `crate::auth`).
    pub auth: Arc<Auth>,
    /// How long a client session may stay unused before the cluster closes it; `None` keeps
    /// sessions until they are evicted for room (`QUORUM_SESSION_TIMEOUT_SECS`).
    pub session_timeout: Option<Duration>,
    /// The TLS certificates this node presents, for `/metrics`. Empty without TLS.
    pub certificates: Vec<Arc<CertificateStatus>>,
}

impl AppState {
    pub fn from_handle(handle: ClusterHandle, request_timeout: Duration) -> Self {
        Self {
            command_tx: handle.command_tx,
            query_tx: handle.query_tx,
            admin_tx: handle.admin_tx,
            backup_tx: handle.backup_tx,
            snapshot_rx: handle.snapshot_rx,
            request_timeout,
            admin_timeout: request_timeout * ADMIN_TIMEOUT_FACTOR,
            max_value_bytes: crate::config::DEFAULT_MAX_VALUE_BYTES,
            http_metrics: Arc::new(HttpMetrics::default()),
            auth: Arc::new(Auth::disabled()),
            session_timeout: None,
            certificates: Vec::new(),
        }
    }

    /// Sets the TLS certificates `/metrics` reports on.
    pub fn with_certificates(mut self, certificates: Vec<Arc<CertificateStatus>>) -> Self {
        self.certificates = certificates;
        self
    }

    /// Sets how long a client session may stay unused (`None`: no limit).
    pub fn with_session_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.session_timeout = timeout;
        self
    }

    /// Sets who may call what.
    pub fn with_auth(mut self, auth: Auth) -> Self {
        self.auth = Arc::new(auth);
        self
    }

    /// Sets the largest value a write may carry.
    pub fn with_max_value_bytes(mut self, max_value_bytes: usize) -> Self {
        self.max_value_bytes = max_value_bytes;
        self
    }
}

/// How big a request body may be before it is refused outright: the largest value
/// base64-encoded, plus room for the JSON around it. The precise limit on the value
/// itself is checked after decoding.
fn body_limit(max_value_bytes: usize) -> usize {
    max_value_bytes.div_ceil(3) * 4 + 4096
}

/// The same for a transaction, whose keys and values together may be as large as one value. The
/// room for the JSON is per operation, and enough for the longest key written with escapes.
fn transaction_body_limit(max_value_bytes: usize) -> usize {
    body_limit(max_value_bytes) + MAX_TRANSACTION_OPERATIONS * 1200
}

pub fn router(state: AppState) -> Router {
    let transactions = post(commit_transaction).layer(DefaultBodyLimit::max(
        transaction_body_limit(state.max_value_bytes),
    ));
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/dashboard", get(dashboard))
        .route("/kv", get(list_keys))
        .route("/kv/{key}", get(get_key))
        .route("/kv/{key}", put(put_key))
        .route("/kv/{key}", delete(delete_key))
        .route("/sessions", post(open_session))
        .route("/transactions", transactions)
        .route("/admin/members", post(add_member))
        .route("/admin/members/{id}", delete(remove_member))
        .route("/admin/backup", get(backup))
        .route("/ws", get(ws_handler))
        // Innermost, so a refused request never reaches a handler or has its body read.
        .layer(middleware::from_fn_with_state(state.clone(), authenticate))
        .layer(DefaultBodyLimit::max(body_limit(state.max_value_bytes)))
        .layer(middleware::from_fn_with_state(state.clone(), observe))
        .with_state(state)
}

/// Routes whose answer is read-only state about the node, which a dashboard served by
/// ANOTHER node must be able to read. Nothing that changes data is ever opened up.
fn is_cross_origin_readable(route: &str) -> bool {
    matches!(route, "/health" | "/metrics")
}

/// Turns away a request whose token is missing, wrong, or too weak for its route (see
/// `crate::auth`). With authentication off it does nothing at all.
async fn authenticate(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if !state.auth.enabled() {
        return next.run(request).await;
    }
    let decision = {
        let route = request
            .extensions()
            .get::<MatchedPath>()
            .map_or("unmatched", |p| p.as_str());
        let token = crate::auth::bearer_token(request.headers());
        state.auth.check(route, request.method(), token)
    };
    match decision {
        Decision::Allow => next.run(request).await,
        Decision::Unauthorized => AppError::Unauthorized.into_response(),
        Decision::Forbidden { needed } => AppError::Forbidden {
            needed: needed.name(),
        }
        .into_response(),
    }
}

/// Counts and times every request under its route TEMPLATE (`/kv/{key}`, not the key a
/// client happened to use, which would give every key its own series), and lets other
/// origins read the read-only endpoints.
async fn observe(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_string(), |p| p.as_str().to_string());
    let started = Instant::now();

    let mut response = next.run(request).await;

    state.http_metrics.record(
        &route,
        method.as_str(),
        response.status().as_u16(),
        started.elapsed(),
    );
    if method == axum::http::Method::GET && is_cross_origin_readable(&route) {
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    response
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.snapshot_rx.borrow().clone())
}

/// Prometheus scrape endpoint.
async fn metrics(State(state): State<AppState>) -> Response {
    let snapshot = state.snapshot_rx.borrow().clone();
    let certificates: Vec<_> = state.certificates.iter().map(|c| c.report()).collect();
    let body = crate::metrics::render(&snapshot, &state.http_metrics.snapshot(), &certificates);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

/// The cluster dashboard: one self-contained page that polls the nodes' `/health`.
async fn dashboard() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
            // The page runs only its own inline script, loads nothing from anywhere,
            // may be fetched from any node (connect-src), and cannot be framed.
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; \
                 connect-src *; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
            ),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        include_str!("dashboard.html"),
    )
        .into_response()
}

/// Queues a request for the cluster without ever waiting for room. A full queue
/// means the node already has all the work it will hold, so the request is turned
/// away at once with `Overloaded` (HTTP 503 + Retry-After) rather than parked
/// here, where a growing pile of waiting requests would only make things worse.
fn enqueue<T>(queue: &mpsc::Sender<T>, item: T) -> Result<(), AppError> {
    match queue.try_send(item) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Full(_)) => Err(AppError::Overloaded),
        Err(mpsc::error::TrySendError::Closed(_)) => Err(AppError::ChannelClosed),
    }
}

/// Waits for the cluster's answer, but never longer than `timeout`.
///
/// Without a deadline, a request to a leader that cannot reach a majority would
/// sit here until the client's own connection timeout fired, and the client
/// would learn nothing. `may_have_applied` says whether giving up here leaves
/// the outcome genuinely unknown (true for writes, false for reads).
async fn await_reply<T>(
    receiver: oneshot::Receiver<T>,
    timeout: Duration,
    may_have_applied: bool,
) -> Result<T, AppError> {
    match tokio::time::timeout(timeout, receiver).await {
        Ok(Ok(reply)) => Ok(reply),
        // The cluster took the request and went away without answering: the node is stopping.
        Ok(Err(_)) if may_have_applied => Err(AppError::StoppedMidWrite),
        Ok(Err(_)) => Err(AppError::ChannelClosed),
        Err(_) => Err(AppError::Timeout { may_have_applied }),
    }
}

const RAW: &str = "application/octet-stream";

/// Validates the key from the URL. A key that does not percent-decode to valid UTF-8, or
/// that breaks the store's key rules, is refused before anything is queued.
fn checked_key(path: Result<Path<String>, PathRejection>) -> Result<String, AppError> {
    let Path(key) = path.map_err(|_| {
        AppError::InvalidKey("the key is not valid UTF-8 once percent-decoding is undone".into())
    })?;
    storage::validate_key(&key).map_err(|e| AppError::InvalidKey(e.to_string()))?;
    Ok(key)
}

/// The media type of a header value, without parameters, lower-cased.
fn media_type(value: &str) -> String {
    value
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

/// `answered` says whether `found` and the value are an answer. A follower that answers reads
/// (`QUORUM_FOLLOWER_READS`) gives one with `is_leader: false`; every other follower only names
/// the leader.
///
/// Before that, `is_leader` was the field clients had to check first - `value: None` alone is
/// ambiguous (could mean "key doesn't exist" on a real leader, or "you hit a
/// follower with no idea who the leader is"). `is_leader` disambiguates that
/// before the client ever looks at `value`.
///
/// For a key that exists, `value_b64` always carries the exact bytes. `value` is the
/// same data as text when (and only when) it is valid UTF-8, so a value is never
/// altered on the way out; a binary value has `value: null` and `found: true`.
#[derive(Serialize)]
struct GetResponse {
    is_leader: bool,
    answered: bool,
    found: bool,
    value: Option<String>,
    value_b64: Option<String>,
    leader_hint: Option<u32>,
}

/// Set to `follower` on an answer to a read that did not come from the leader.
const ANSWERED_BY: &str = "quorum-answered-by";

fn read_answer(
    value: Option<Vec<u8>>,
    wants_raw: bool,
    is_leader: bool,
) -> Result<Response, AppError> {
    match value {
        Some(bytes) if wants_raw => Ok(([(header::CONTENT_TYPE, RAW)], bytes).into_response()),
        None if wants_raw => Err(AppError::KeyNotFound),
        value => Ok(Json(GetResponse {
            is_leader,
            answered: true,
            found: value.is_some(),
            value_b64: value.as_deref().map(base64::encode),
            value: value.and_then(|bytes| String::from_utf8(bytes).ok()),
            leader_hint: None,
        })
        .into_response()),
    }
}

async fn get_key(
    State(state): State<AppState>,
    path: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let key = checked_key(path)?;
    let wants_raw = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|accept| accept.split(',').any(|part| media_type(part) == RAW));

    let (respond_to, receiver) = oneshot::channel();
    let read = Read::Key(key);
    enqueue(&state.query_tx, ClientQuery { read, respond_to })?;

    match await_reply(receiver, state.request_timeout, false).await? {
        QueryResult::Value(value) => read_answer(value, wants_raw, true),
        QueryResult::FollowerValue(value) => {
            let mut response = read_answer(value, wants_raw, false).into_response();
            response
                .headers_mut()
                .insert(ANSWERED_BY, HeaderValue::from_static("follower"));
            Ok(response)
        }
        QueryResult::NotLeader { leader_hint } if wants_raw => {
            Err(AppError::NotLeader { leader_hint })
        }
        QueryResult::NotLeader { leader_hint } => Ok(Json(GetResponse {
            is_leader: false,
            answered: false,
            found: false,
            value: None,
            value_b64: None,
            leader_hint,
        })
        .into_response()),
        QueryResult::Overloaded => Err(AppError::Overloaded),
        QueryResult::Page { .. } => unreachable!("one key was asked for"),
    }
}

/// Keys in a page of `GET /kv` if the request does not say, and the most it may ask for.
const DEFAULT_PAGE_KEYS: usize = 100;
const MAX_PAGE_KEYS: usize = 1000;
/// About how many bytes of keys and values one page holds. The node does nothing else while it
/// copies them.
const MAX_PAGE_BYTES: usize = 1 << 20;

/// The query of `GET /kv`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    #[serde(default)]
    prefix: String,
    after: Option<String>,
    limit: Option<usize>,
    /// `false` leaves the values out.
    values: Option<bool>,
}

#[derive(Serialize)]
struct ListedKeyBody {
    key: String,
    /// The value as text, when it is valid UTF-8; `value_b64` always has the exact bytes. Both
    /// are left out if the request asked for keys only.
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_b64: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at_ms: Option<u64>,
}

/// The same fields as an answer to a read of one key, with a page of keys in place of the value.
#[derive(Serialize)]
struct ListResponse {
    is_leader: bool,
    answered: bool,
    keys: Vec<ListedKeyBody>,
    /// Send this as `after` to get the next page; `null` if this is the last.
    next: Option<String>,
    leader_hint: Option<u32>,
}

fn list_answer(page: Page, is_leader: bool) -> ListResponse {
    let next = page.entries.last().filter(|_| page.more);
    ListResponse {
        is_leader,
        answered: true,
        next: next.map(|last| last.key.clone()),
        keys: page
            .entries
            .into_iter()
            .map(|entry| ListedKeyBody {
                key: entry.key,
                value_b64: entry.value.as_deref().map(base64::encode),
                value: entry.value.and_then(|bytes| String::from_utf8(bytes).ok()),
                expires_at_ms: entry.expires_at_ms,
            })
            .collect(),
        leader_hint: None,
    }
}

/// Lists the keys that start with a prefix, in order, a page at a time.
async fn list_keys(
    State(state): State<AppState>,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Response, AppError> {
    let Query(query) = query.map_err(|e| AppError::BadRequest(e.body_text()))?;
    let limit = query.limit.unwrap_or(DEFAULT_PAGE_KEYS);
    if !(1..=MAX_PAGE_KEYS).contains(&limit) {
        return Err(AppError::BadRequest(format!(
            "limit must be between 1 and {MAX_PAGE_KEYS}, got {limit}"
        )));
    }
    let read = Read::Keys(Listing {
        prefix: query.prefix,
        after: query.after,
        limit,
        max_bytes: MAX_PAGE_BYTES,
        values: query.values.unwrap_or(true),
    });
    let (respond_to, receiver) = oneshot::channel();
    enqueue(&state.query_tx, ClientQuery { read, respond_to })?;

    match await_reply(receiver, state.request_timeout, false).await? {
        QueryResult::Page {
            page,
            from_follower: false,
        } => Ok(Json(list_answer(page, true)).into_response()),
        QueryResult::Page { page, .. } => {
            let from = [(ANSWERED_BY, HeaderValue::from_static("follower"))];
            Ok((from, Json(list_answer(page, false))).into_response())
        }
        QueryResult::NotLeader { leader_hint } => Ok(Json(ListResponse {
            is_leader: false,
            answered: false,
            keys: Vec::new(),
            next: None,
            leader_hint,
        })
        .into_response()),
        QueryResult::Overloaded => Err(AppError::Overloaded),
        QueryResult::Value(_) | QueryResult::FollowerValue(_) => {
            unreachable!("a page was asked for")
        }
    }
}

/// The JSON form of a write: the value as text, or as base64 for bytes that are not
/// text. Exactly one of the two.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutBody {
    value: Option<String>,
    value_b64: Option<String>,
}

#[derive(Serialize)]
struct WriteResponse {
    is_leader: bool,
    applied: bool,
    leader_hint: Option<u32>,
    /// True when this was a retried copy of a session write that had already been applied:
    /// the write is in effect, and this copy changed nothing.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    duplicate: bool,
    /// The id of the session a `POST /sessions` opened.
    #[serde(skip_serializing_if = "Option::is_none")]
    client_id: Option<u64>,
}

/// The header naming the client session a write belongs to (the id `POST /sessions` gave).
pub const CLIENT_ID_HEADER: &str = "quorum-client-id";
/// The header numbering the write within its session, from 1. A retry sends the same number.
pub const SEQ_HEADER: &str = "quorum-seq";
/// The header giving the lowest number the client has not yet had an answer for. Every
/// write below it is settled, so the cluster may forget it. Defaults to 1.
pub const FIRST_UNANSWERED_HEADER: &str = "quorum-first-unanswered";

/// The header that makes a key expire: after how many milliseconds. Without it the key stays until
/// it is deleted, whatever an earlier write to it said.
pub const TTL_HEADER: &str = "quorum-ttl-ms";

/// How long the key a PUT writes is to live, from its headers.
fn ttl_ms(headers: &HeaderMap) -> Result<Option<u64>, AppError> {
    let Some(value) = headers.get(TTL_HEADER) else {
        return Ok(None);
    };
    let ttl_ms = value
        .to_str()
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .ok_or_else(|| {
            AppError::BadRequest(format!("{TTL_HEADER} must be a number of milliseconds"))
        })?;
    storage::validate_ttl_ms(ttl_ms).map_err(|e| AppError::BadRequest(e.to_string()))?;
    Ok(Some(ttl_ms))
}

/// The command for a transaction, some of whose writes expire: by position, after how many
/// milliseconds from now on this node's clock. Only the leader's clock ever counts: any other
/// node refuses the write.
fn transaction_command(transaction: Transaction, ttls: BTreeMap<u32, u64>) -> Command {
    if ttls.is_empty() {
        return Command::Transaction(transaction);
    }
    let now_ms = raft_core::clock::wall_ms();
    let expires = |(position, ttl_ms)| (position, now_ms.saturating_add(ttl_ms));
    Command::ExpiringTransaction {
        transaction,
        expires_at_ms: ttls.into_iter().map(expires).collect(),
    }
}

/// A write's session, from its headers: `None` for a write outside any session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SessionTag {
    client_id: u64,
    seq: u64,
    first_unanswered: u64,
}

fn session_tag(headers: &HeaderMap) -> Result<Option<SessionTag>, AppError> {
    let number = |name: &str| -> Result<Option<u64>, AppError> {
        match headers.get(name) {
            None => Ok(None),
            Some(value) => value
                .to_str()
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|n| *n > 0)
                .map(Some)
                .ok_or_else(|| AppError::BadRequest(format!("{name} must be a positive integer"))),
        }
    };
    let client_id = number(CLIENT_ID_HEADER)?;
    let seq = number(SEQ_HEADER)?;
    let first_unanswered = number(FIRST_UNANSWERED_HEADER)?;
    match (client_id, seq) {
        (None, None) if first_unanswered.is_none() => Ok(None),
        (Some(client_id), Some(seq)) => {
            let first_unanswered = first_unanswered.unwrap_or(1);
            if first_unanswered > seq {
                return Err(AppError::BadRequest(format!(
                    "{FIRST_UNANSWERED_HEADER} cannot be above {SEQ_HEADER}: this write itself is unanswered"
                )));
            }
            Ok(Some(SessionTag {
                client_id,
                seq,
                first_unanswered,
            }))
        }
        _ => Err(AppError::BadRequest(format!(
            "a session write needs both {CLIENT_ID_HEADER} and {SEQ_HEADER}"
        ))),
    }
}

/// Stamps a session command with this node's clock and the idle limit, when a limit is set, so
/// the cluster can close idle sessions. Only the leader's stamp ever reaches the log: a node
/// that is not the leader refuses the write.
fn timed(command: Command, session_timeout: Option<Duration>) -> Command {
    let Some(timeout) = session_timeout else {
        return command;
    };
    Command::Timed {
        now_ms: raft_core::clock::wall_ms(),
        idle_timeout_ms: timeout.as_millis() as u64,
        command: Box::new(command),
    }
}

/// Wraps a key-value write in its session, if it has one, stamped as [`timed`] says.
fn in_session(command: Command, tag: Option<SessionTag>) -> Command {
    match tag {
        None => command,
        Some(tag) => Command::Session {
            client_id: tag.client_id,
            seq: tag.seq,
            first_unanswered: tag.first_unanswered,
            command: Box::new(command),
        },
    }
}

/// A write in a session is stamped; one outside any session is left as it is.
fn stamped(command: Command, tag: Option<SessionTag>, timeout: Option<Duration>) -> Command {
    match tag {
        Some(_) => timed(command, timeout),
        None => command,
    }
}

/// The value two JSON fields give: `value` is text, `value_b64` any bytes. `None` if neither is
/// there.
fn json_value(
    value: Option<String>,
    value_b64: Option<String>,
) -> Result<Option<Vec<u8>>, AppError> {
    match (value, value_b64) {
        (None, None) => Ok(None),
        (Some(text), None) => Ok(Some(text.into_bytes())),
        (None, Some(encoded)) => base64::decode(&encoded)
            .map(Some)
            .map_err(|e| AppError::BadRequest(format!("value_b64 is not valid base64: {e}"))),
        (Some(_), Some(_)) => Err(AppError::BadRequest(
            "send either value or value_b64, not both".into(),
        )),
    }
}

/// Works out the value a PUT carries: the raw body for `application/octet-stream`, or
/// the decoded field of a JSON body.
fn put_value(headers: &HeaderMap, body: &[u8]) -> Result<Vec<u8>, AppError> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(media_type)
        .unwrap_or_default();
    match content_type.as_str() {
        RAW => Ok(body.to_vec()),
        "application/json" => {
            let parsed: PutBody = serde_json::from_slice(body)
                .map_err(|e| AppError::BadRequest(format!("the request body is not valid: {e}")))?;
            json_value(parsed.value, parsed.value_b64)?
                .ok_or_else(|| AppError::BadRequest("the body needs a value or a value_b64".into()))
        }
        _ => Err(AppError::UnsupportedMediaType),
    }
}

/// Submits a write and waits for it to be committed and applied. Shared by PUT
/// and DELETE so both have identical redirect, timeout and leadership-loss
/// behaviour.
async fn submit_write(state: &AppState, command: Command) -> Result<Json<WriteResponse>, AppError> {
    let (respond_to, receiver) = oneshot::channel();
    enqueue(
        &state.command_tx,
        ClientCommand {
            command,
            respond_to,
        },
    )?;

    let applied = |duplicate, client_id| {
        Ok(Json(WriteResponse {
            is_leader: true,
            applied: true,
            leader_hint: None,
            duplicate,
            client_id,
        }))
    };
    match await_reply(receiver, state.request_timeout, true).await? {
        ClientCommandResult::Applied(_) => applied(false, None),
        ClientCommandResult::Duplicate => applied(true, None),
        ClientCommandResult::SessionOpened(id) => applied(false, Some(id)),
        ClientCommandResult::NotLeader { leader_hint } => Ok(Json(WriteResponse {
            is_leader: false,
            applied: false,
            leader_hint,
            duplicate: false,
            client_id: None,
        })),
        // Only a transaction is ever answered so, and its handler fills in the key.
        ClientCommandResult::Conflict { failed_check } => Err(AppError::Conflict {
            failed_check,
            key: String::new(),
        }),
        ClientCommandResult::LeadershipLost => Err(AppError::LeadershipLost),
        ClientCommandResult::Overloaded => Err(AppError::Overloaded),
        ClientCommandResult::SessionUnknown => Err(AppError::SessionUnknown),
        ClientCommandResult::SessionFull => Err(AppError::SessionFull),
    }
}

/// Opens a client session. Writes sent with its id and a number per write are applied at
/// most once, however often they are retried.
async fn open_session(State(state): State<AppState>) -> Result<Json<WriteResponse>, AppError> {
    submit_write(&state, session_registration(state.session_timeout)).await
}

/// What `POST /sessions` puts in the log: stamped when sessions have an idle limit.
fn session_registration(session_timeout: Option<Duration>) -> Command {
    timed(Command::RegisterSession, session_timeout)
}

/// The body of a write, or why there is none.
fn received(
    body: Result<Bytes, BytesRejection>,
    max_value_bytes: usize,
) -> Result<Bytes, AppError> {
    body.map_err(|rejection| {
        if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            AppError::ValueTooLarge {
                detail: format!("the request is larger than the limit of {max_value_bytes} bytes"),
            }
        } else {
            AppError::BadRequest("the request body could not be read".into())
        }
    })
}

/// A check in a transaction: the key and exactly one of what it must hold (`value` or
/// `value_b64`) and whether it must exist at all.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckBody {
    key: String,
    value: Option<String>,
    value_b64: Option<String>,
    exists: Option<bool>,
}

/// A write in a transaction: the key and exactly one of its new value and `"delete": true`. A
/// new value may come with the time after which the key expires.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransactionWriteBody {
    key: String,
    value: Option<String>,
    value_b64: Option<String>,
    #[serde(default)]
    delete: bool,
    ttl_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransactionBody {
    #[serde(default)]
    checks: Vec<CheckBody>,
    writes: Vec<TransactionWriteBody>,
}

/// The transaction, and which of its writes expire: by position, after how many milliseconds.
fn parse_transaction(body: &[u8]) -> Result<(Transaction, BTreeMap<u32, u64>), AppError> {
    let parsed: TransactionBody = serde_json::from_slice(body)
        .map_err(|e| AppError::BadRequest(format!("the request body is not valid: {e}")))?;
    let mut transaction = Transaction::default();
    let mut ttls = BTreeMap::new();
    for check in parsed.checks {
        let expected = match (json_value(check.value, check.value_b64)?, check.exists) {
            (Some(value), None) => Expected::Value(value),
            (None, Some(true)) => Expected::Present,
            (None, Some(false)) => Expected::Absent,
            _ => {
                return Err(AppError::BadRequest(format!(
                    "the check on key {:?} needs exactly one of value, value_b64 and exists",
                    check.key
                )))
            }
        };
        transaction.checks.push(Check {
            key: check.key,
            expected,
        });
    }
    for (position, write) in (0u32..).zip(parsed.writes) {
        let value = json_value(write.value, write.value_b64)?;
        if value.is_some() == write.delete {
            return Err(AppError::BadRequest(format!(
                "the write to key {:?} needs exactly one of value, value_b64 and \"delete\": true",
                write.key
            )));
        }
        if let Some(ttl_ms) = write.ttl_ms {
            if write.delete {
                return Err(AppError::BadRequest(format!(
                    "the write to key {:?} deletes it, so it cannot have a ttl_ms",
                    write.key
                )));
            }
            storage::validate_ttl_ms(ttl_ms).map_err(|e| AppError::BadRequest(e.to_string()))?;
            ttls.insert(position, ttl_ms);
        }
        transaction.writes.push(Write {
            key: write.key,
            value,
        });
    }
    transaction
        .validate()
        .map_err(|e| AppError::BadRequest(e.to_string()))?;
    Ok((transaction, ttls))
}

/// Makes several writes that take effect together, if every check holds.
async fn commit_transaction(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<WriteResponse>, AppError> {
    let tag = session_tag(&headers)?;
    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| media_type(v) == "application/json");
    if !is_json {
        return Err(AppError::TransactionNotJson);
    }
    let (transaction, ttls) = parse_transaction(&received(body, state.max_value_bytes)?)?;
    if transaction.size() > state.max_value_bytes {
        return Err(AppError::ValueTooLarge {
            detail: format!(
                "the keys and values of the transaction are {} bytes together, and the limit is {}",
                transaction.size(),
                state.max_value_bytes
            ),
        });
    }
    let checked: Vec<String> = transaction.checks.iter().map(|c| c.key.clone()).collect();
    let command = in_session(transaction_command(transaction, ttls), tag);
    submit_write(&state, stamped(command, tag, state.session_timeout))
        .await
        .map_err(|error| match error {
            AppError::Conflict { failed_check, .. } => AppError::Conflict {
                failed_check,
                key: checked
                    .get(failed_check as usize)
                    .cloned()
                    .unwrap_or_default(),
            },
            other => other,
        })
}

async fn put_key(
    State(state): State<AppState>,
    path: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<WriteResponse>, AppError> {
    let key = checked_key(path)?;
    let tag = session_tag(&headers)?;
    let ttl_ms = ttl_ms(&headers)?;
    let body = received(body, state.max_value_bytes)?;
    let value = put_value(&headers, &body)?;
    if value.len() > state.max_value_bytes {
        return Err(AppError::ValueTooLarge {
            detail: format!(
                "{} bytes, and the limit is {}",
                value.len(),
                state.max_value_bytes
            ),
        });
    }
    let command = match ttl_ms {
        None => Command::Put { key, value },
        Some(ttl_ms) => {
            let write = Write {
                key,
                value: Some(value),
            };
            let transaction = Transaction {
                checks: Vec::new(),
                writes: vec![write],
            };
            transaction_command(transaction, BTreeMap::from([(0, ttl_ms)]))
        }
    };
    let command = in_session(command, tag);
    submit_write(&state, stamped(command, tag, state.session_timeout)).await
}

async fn delete_key(
    State(state): State<AppState>,
    path: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
) -> Result<Json<WriteResponse>, AppError> {
    let key = checked_key(path)?;
    let tag = session_tag(&headers)?;
    let command = in_session(Command::Delete { key }, tag);
    submit_write(&state, stamped(command, tag, state.session_timeout)).await
}

#[derive(Deserialize)]
struct AddMemberBody {
    id: u32,
    addr: String,
}

#[derive(Serialize)]
struct MembershipResponse {
    is_leader: bool,
    applied: bool,
    leader_hint: Option<u32>,
    /// The voting members once the change took effect.
    members: Vec<u32>,
}

/// Submits a membership change and waits until it is committed. A refused change
/// is a 409 (nothing was logged, safe to retry); losing leadership or timing out
/// mid-change is a 503/504 that says the outcome is unknown, like a write. Look at
/// `/health` on any node to see what the membership actually is.
async fn submit_membership_change(
    state: &AppState,
    change: MembershipChange,
) -> Result<Json<MembershipResponse>, AppError> {
    let (respond_to, receiver) = oneshot::channel();
    // A new node first receives all data, which takes as long as there is data. The leader ends
    // that itself when it stops making progress (or when it no longer leads), and always answers.
    let takes_long = matches!(change, MembershipChange::Add { .. });
    enqueue(&state.admin_tx, ClientAdmin { change, respond_to })?;
    let result = if takes_long {
        receiver.await.map_err(|_| AppError::StoppedMidWrite)
    } else {
        await_reply(receiver, state.admin_timeout, true).await
    };

    match result? {
        AdminResult::Applied { members } => Ok(Json(MembershipResponse {
            is_leader: true,
            applied: true,
            leader_hint: None,
            members,
        })),
        AdminResult::NotLeader { leader_hint } => Ok(Json(MembershipResponse {
            is_leader: false,
            applied: false,
            leader_hint,
            members: Vec::new(),
        })),
        AdminResult::Rejected(reason) => Err(AppError::MembershipRejected(reason)),
        AdminResult::LeadershipLost => Err(AppError::LeadershipLost),
    }
}

async fn add_member(
    State(state): State<AppState>,
    Json(body): Json<AddMemberBody>,
) -> Result<Json<MembershipResponse>, AppError> {
    submit_membership_change(
        &state,
        MembershipChange::Add {
            id: body.id,
            addr: body.addr,
        },
    )
    .await
}

async fn remove_member(
    State(state): State<AppState>,
    Path(id): Path<u32>,
) -> Result<Json<MembershipResponse>, AppError> {
    submit_membership_change(&state, MembershipChange::Remove { id }).await
}

/// The log index a backup reaches: everything up to it is in the backup.
const BACKUP_INDEX: &str = "quorum-backup-index";

/// Takes a backup and sends it as a file (see `crate::cluster::BackupFile`).
///
/// Waiting for the leader to prove itself has a limit, like everything else that depends on
/// other nodes. Writing the file has none: it takes as long as there is data, and it always ends.
async fn backup(State(state): State<AppState>) -> Result<Response, AppError> {
    let (respond_to, receiver) = oneshot::channel();
    enqueue(&state.backup_tx, ClientBackup { respond_to })?;
    let written = match await_reply(receiver, state.admin_timeout, false).await? {
        BackupReply::Writing(written) => written,
        BackupReply::NotLeader { leader_hint } => return Err(AppError::NotLeader { leader_hint }),
        BackupReply::Busy => return Err(AppError::BackupInProgress),
    };
    let backup = written
        .await
        .map_err(|_| AppError::ChannelClosed)?
        .map_err(AppError::BackupFailed)?;
    let index = backup.metadata.last_included_index;
    let (length, body) = backup_stream::body(backup, backup_stream::STALLED_AFTER);
    Ok((
        [
            (header::CONTENT_TYPE, RAW.to_string()),
            // With this a client can tell a download that broke off from a complete one.
            (header::CONTENT_LENGTH, length.to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"quorum-backup-{index}.snap\""),
            ),
            (header::CACHE_CONTROL, "no-store".to_string()),
            (
                header::HeaderName::from_static(BACKUP_INDEX),
                index.to_string(),
            ),
        ],
        body,
    )
        .into_response())
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    ws.on_upgrade(move |socket| stream_snapshots(socket, state.snapshot_rx))
}

async fn stream_snapshots(
    mut socket: WebSocket,
    mut snapshot_rx: watch::Receiver<ClusterSnapshot>,
) {
    let initial = snapshot_rx.borrow().clone();
    if send_snapshot(&mut socket, &initial).await.is_err() {
        return;
    }

    loop {
        if snapshot_rx.changed().await.is_err() {
            return;
        }
        let snapshot = snapshot_rx.borrow().clone();
        if send_snapshot(&mut socket, &snapshot).await.is_err() {
            return;
        }
    }
}

async fn send_snapshot(
    socket: &mut WebSocket,
    snapshot: &ClusterSnapshot,
) -> Result<(), axum::Error> {
    let payload = serde_json::to_string(snapshot).unwrap_or_default();
    socket.send(Message::Text(payload.into())).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.insert(*name, HeaderValue::from_str(value).unwrap());
        }
        map
    }

    #[test]
    fn a_write_without_session_headers_is_outside_any_session() {
        assert_eq!(session_tag(&HeaderMap::new()).unwrap(), None);
    }

    #[test]
    fn session_headers_are_read_and_first_unanswered_defaults_to_one() {
        let tag = session_tag(&headers(&[(CLIENT_ID_HEADER, "7"), (SEQ_HEADER, "3")])).unwrap();
        assert_eq!(
            tag,
            Some(SessionTag {
                client_id: 7,
                seq: 3,
                first_unanswered: 1
            })
        );
        let tag = session_tag(&headers(&[
            (CLIENT_ID_HEADER, "7"),
            (SEQ_HEADER, "3"),
            (FIRST_UNANSWERED_HEADER, "2"),
        ]))
        .unwrap();
        assert_eq!(tag.unwrap().first_unanswered, 2);
    }

    #[test]
    fn half_a_session_or_bad_numbers_are_refused() {
        for bad in [
            headers(&[(CLIENT_ID_HEADER, "7")]),
            headers(&[(SEQ_HEADER, "1")]),
            headers(&[(FIRST_UNANSWERED_HEADER, "1")]),
            headers(&[(CLIENT_ID_HEADER, "x"), (SEQ_HEADER, "1")]),
            headers(&[(CLIENT_ID_HEADER, "7"), (SEQ_HEADER, "0")]),
            headers(&[(CLIENT_ID_HEADER, "7"), (SEQ_HEADER, "-1")]),
            headers(&[
                (CLIENT_ID_HEADER, "7"),
                (SEQ_HEADER, "2"),
                (FIRST_UNANSWERED_HEADER, "3"),
            ]),
        ] {
            assert!(
                matches!(session_tag(&bad), Err(AppError::BadRequest(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn a_session_write_wraps_the_key_value_command() {
        let put = Command::Put {
            key: "k".into(),
            value: b"v".to_vec(),
        };
        assert_eq!(in_session(put.clone(), None), put);
        let tag = Some(SessionTag {
            client_id: 4,
            seq: 9,
            first_unanswered: 8,
        });
        // Without a limit nothing is stamped; a write outside a session never is.
        assert_eq!(stamped(put.clone(), tag, None), put);
        let minute = Some(Duration::from_secs(60));
        assert_eq!(stamped(put.clone(), None, minute), put);
        match stamped(put.clone(), tag, minute) {
            Command::Timed {
                now_ms,
                idle_timeout_ms,
                command,
            } => {
                assert_eq!(idle_timeout_ms, 60_000);
                assert!(now_ms > 1_700_000_000_000, "{now_ms}");
                assert_eq!(*command, put);
            }
            other => panic!("not stamped: {other:?}"),
        }
        assert_eq!(session_registration(None), Command::RegisterSession);
        assert!(matches!(
            session_registration(minute),
            Command::Timed { command, .. } if *command == Command::RegisterSession
        ));
        assert_eq!(
            in_session(
                put.clone(),
                Some(SessionTag {
                    client_id: 4,
                    seq: 9,
                    first_unanswered: 8
                })
            ),
            Command::Session {
                client_id: 4,
                seq: 9,
                first_unanswered: 8,
                command: Box::new(put),
            }
        );
    }
}
