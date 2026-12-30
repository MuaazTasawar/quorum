use crate::auth::Auth;
use raft_core::{ElectionTimeoutConfig, Membership, NodeId};
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;
use storage::{DataMode, DiskOptions};

/// How long an HTTP request may wait for the cluster before the API gives up and
/// answers with a 504. Deliberately shorter than the client SDK's own 5 s
/// timeout, so a client hears a definite "timed out, outcome unknown" from the
/// server instead of giving up on a connection it can no longer interpret.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_millis(3000);

/// How long a node being added to the cluster may take to catch up on the log
/// before the leader gives up on it and abandons the request. A node that never
/// catches up (wrong address, crashed, far too slow) must not be able to hold the
/// single membership-change slot forever.
pub const DEFAULT_CATCH_UP_TIMEOUT: Duration = Duration::from_millis(20_000);

/// The shortest time a follower waits for its leader before it starts an election; it waits a
/// random time between this and twice this. The leader sends heartbeats at a quarter of it.
///
/// It has to be comfortably longer than the slowest disk flush a node will ever do, because a
/// node that is busy flushing sends no heartbeats and answers no one: with a timeout shorter
/// than a flush, a write burst on a slow disk makes followers elect a new leader again and
/// again. 1 s is the common default for this (etcd uses it); lower it only for fast storage
/// where quick failover matters more.
pub const DEFAULT_ELECTION_TIMEOUT: Duration = Duration::from_millis(1000);

/// Snapshot after this many applied entries, by default. A snapshot bounds the disk the
/// log uses and the time a restart spends replaying it; a follower or new node that has
/// fallen behind the compacted part of the log is brought up to date with the snapshot.
pub const DEFAULT_SNAPSHOT_THRESHOLD: u64 = 10_000;

/// How big each piece of a snapshot sent to a follower is, by default.
pub const DEFAULT_SNAPSHOT_CHUNK_BYTES: u64 = 64 * 1024;
/// Default for `QUORUM_MAX_APPEND_BYTES`: about how many bytes of entries one AppendEntries
/// message to a follower may carry.
pub const DEFAULT_MAX_APPEND_BYTES: usize = 1024 * 1024;
/// Largest `QUORUM_MAX_APPEND_BYTES` accepted: with the largest value on top it still fits
/// in one message on the wire (64 MiB).
pub const MAX_MAX_APPEND_BYTES: usize = 32 * 1024 * 1024;

/// The largest value, in bytes, the HTTP API accepts by default. A value travels in a log
/// entry, is copied to every node, and is held in memory (and in every snapshot), so very
/// large ones belong in an object store with a pointer here.
pub const DEFAULT_MAX_VALUE_BYTES: usize = 1024 * 1024;

/// The most log, in bytes, a leader keeps by default for a member that has stopped answering.
/// Past it the log is trimmed and that member is sent a snapshot when it comes back.
pub const DEFAULT_MAX_LAG_BYTES: u64 = 64 * 1024 * 1024;

/// How many log entries are kept behind a snapshot, by default, so that a follower
/// that is only slightly behind can still be sent entries rather than a snapshot.
pub const DEFAULT_SNAPSHOT_RETAIN: u64 = 1000;

/// How this node answers reads.
///
/// `Linearizable` (the default) confirms with a majority that this node is still
/// the leader before answering, so a read can never return data that a newer
/// leader has already overwritten. It costs one extra round trip to the followers.
///
/// `Local` answers straight from this node's own applied state. It is faster, but
/// a leader that has just been cut off from the cluster, and does not yet know it,
/// can return a stale value. Opt in with `QUORUM_LOCAL_READS=true` only if that
/// trade is acceptable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadMode {
    Linearizable,
    /// As current as `Linearizable`, and followers answer too, after asking the leader for its
    /// commit index. Opt in with `QUORUM_FOLLOWER_READS=true`, once every node runs a build
    /// that knows the question (an older one closes the connection when it gets it).
    AnyNode,
    Local,
}

/// Default capacity of every queue between the parts of a node (client requests,
/// inbound peer messages, each peer's outbound messages), and the most client
/// requests one node will hold in flight.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

/// Default most requests handled together as one batch (one disk sync, one round
/// of replication).
pub const DEFAULT_MAX_BATCH: usize = 128;

/// Sizes that bound how much work a node will hold at once. Every queue is
/// bounded so that a node under more load than it can carry pushes back on its
/// callers (an HTTP 503 with `Retry-After`, or TCP backpressure from a peer)
/// instead of growing memory until it falls over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Capacity of each internal queue, and the cap on writes (and on reads)
    /// waiting for the cluster at any moment.
    pub channel_capacity: usize,
    /// Most queued requests taken together as one batch: they share a single
    /// `fsync` and a single replication round.
    pub max_batch: usize,
    /// About how many bytes of entries one AppendEntries message may carry (an entry larger
    /// than this still goes, alone).
    pub max_append_bytes: usize,
    /// The most log a leader keeps only because a member that no longer answers has not
    /// confirmed it. 0 means no limit: it is kept until the member returns or is removed.
    pub max_lag_bytes: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            max_batch: DEFAULT_MAX_BATCH,
            max_append_bytes: DEFAULT_MAX_APPEND_BYTES,
            max_lag_bytes: DEFAULT_MAX_LAG_BYTES,
        }
    }
}

/// Static configuration for one node. Loaded from environment variables
/// rather than a config file so docker-compose (Phase 11) can set each
/// node up purely through its `environment:` block.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub id: NodeId,
    pub listen_addr: String,
    pub metrics_addr: String,
    pub peers: HashMap<NodeId, String>,
    pub storage_dir: PathBuf,
    pub read_mode: ReadMode,
    pub limits: Limits,
    /// True for a node that is being ADDED to a cluster that already exists. Such
    /// a node starts as a non-voter: it must not hold elections of its own (it
    /// would be a one-node majority of nothing) until the cluster's log tells it
    /// it is a member. `peers` then lists the current members, so it can answer
    /// the leader that sends it the log.
    pub join: bool,
    /// How long a joining node gets to catch up before the leader abandons it.
    pub catch_up_timeout: Duration,
    /// How long a follower waits for its leader before it starts an election, and how often
    /// the leader sends heartbeats (derived from it). See [`DEFAULT_ELECTION_TIMEOUT`].
    pub election_timeout: ElectionTimeoutConfig,
    /// Take a snapshot once this many entries have been applied since the last one.
    /// 0 turns snapshots, and with them log compaction, off.
    pub snapshot_threshold: u64,
    /// Size of each piece a snapshot is sent in when a follower needs it.
    pub snapshot_chunk_bytes: usize,
    /// How many entries to keep in the log behind the newest snapshot.
    pub snapshot_retain: u64,
    /// Whether the keys and values are kept in memory or on the disk.
    pub data: DataMode,
    /// The highest cluster version this node agrees to. While it is lower than what the build
    /// supports, every node can go back to the build it had.
    pub max_cluster_version: u32,
}

impl NodeConfig {
    /// What this node says first on every connection it makes.
    pub fn hello(&self) -> raft_core::RpcMessage {
        raft_core::RpcMessage::Hello {
            node_id: self.id,
            supports: storage::CLUSTER_VERSION,
            allows: self.max_cluster_version,
        }
    }

    /// The membership this node starts from, before any configuration entry in
    /// its log is applied: the configured peers plus this node itself, or, for a
    /// joining node, the peers alone. The log is the source of truth from there on;
    /// this is only the bootstrap configuration the first entries build upon, so
    /// it must stay the same across restarts of the same node.
    pub fn base_membership(&self) -> Membership {
        let mut members: Vec<(NodeId, String)> = self
            .peers
            .iter()
            .map(|(&id, addr)| (id, addr.clone()))
            .collect();
        if !self.join {
            members.push((self.id, self.listen_addr.clone()));
        }
        Membership::new(members)
    }

    /// Expected vars:
    ///   QUORUM_NODE_ID=1
    ///   QUORUM_LISTEN_ADDR=0.0.0.0:7000
    ///   QUORUM_METRICS_ADDR=0.0.0.0:8000
    ///   QUORUM_PEERS=2=node2:7000,3=node3:7000
    ///   QUORUM_STORAGE_DIR=/data
    ///   QUORUM_REQUEST_TIMEOUT_MS=3000   (optional, see `request_timeout_from_env`)
    ///   QUORUM_LOCAL_READS=false         (optional; true = fast but possibly stale reads)
    ///   QUORUM_CHANNEL_CAPACITY=1024     (optional; size of every internal queue)
    ///   QUORUM_MAX_BATCH=128             (optional; most requests per disk sync)
    ///   QUORUM_JOIN=true                 (optional; this node is being added to an
    ///                                     existing cluster, PEERS lists its members)
    ///   QUORUM_CATCH_UP_TIMEOUT_MS=20000 (optional; how long a joining node may
    ///                                     make no progress before it is given up)
    ///   QUORUM_ELECTION_TIMEOUT_MS=1000  (optional; 50..=60000. A follower waits this long
    ///                                     (to twice this) for its leader before electing;
    ///                                     heartbeats are sent at a quarter of it. Keep it well
    ///                                     above the slowest disk flush on the machine)
    ///   QUORUM_HEARTBEAT_MS=250          (optional; how often the leader sends heartbeats,
    ///                                     10 ms up to half the election timeout; default a
    ///                                     quarter of it)
    ///   QUORUM_SNAPSHOT_THRESHOLD=10000  (optional; snapshot after this many applied
    ///                                     entries; 0 = never)
    ///   QUORUM_SNAPSHOT_CHUNK_BYTES=65536 (optional; size of each piece of a snapshot
    ///                                     sent to a follower that needs it)
    ///   QUORUM_SNAPSHOT_RETAIN=1000      (optional; log entries kept behind a snapshot)
    ///   QUORUM_DATA=memory               (optional; `disk` keeps the keys and values in a file,
    ///                                     for more data than fits in memory)
    ///   QUORUM_DISK_CACHE_BYTES=268435456 (optional; with QUORUM_DATA=disk: the most memory used
    ///                                     to hold parts of that file)
    ///   QUORUM_CHECK_DATA=false          (optional; with QUORUM_DATA=disk: read the whole file
    ///                                     at startup and compare it with its checksums)
    ///   QUORUM_MAX_CLUSTER_VERSION       (optional; keeps the cluster at this version, so that
    ///                                     after an upgrade every node can still go back)
    pub fn from_env() -> anyhow::Result<Self> {
        let id: NodeId = std::env::var("QUORUM_NODE_ID")
            .map_err(|_| anyhow::anyhow!("QUORUM_NODE_ID not set"))?
            .parse()?;
        let listen_addr =
            std::env::var("QUORUM_LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:7000".to_string());
        let metrics_addr =
            std::env::var("QUORUM_METRICS_ADDR").unwrap_or_else(|_| "0.0.0.0:8000".to_string());
        let storage_dir: PathBuf = std::env::var("QUORUM_STORAGE_DIR")
            .unwrap_or_else(|_| "./data".to_string())
            .into();

        let mut peers = HashMap::new();
        if let Ok(raw) = std::env::var("QUORUM_PEERS") {
            for entry in raw.split(',').filter(|s| !s.is_empty()) {
                let (id_str, addr) = entry
                    .split_once('=')
                    .ok_or_else(|| anyhow::anyhow!("bad QUORUM_PEERS entry: {entry}"))?;
                peers.insert(id_str.parse()?, addr.to_string());
            }
        }

        let read_mode = parse_read_mode(
            std::env::var("QUORUM_LOCAL_READS").ok().as_deref(),
            std::env::var("QUORUM_FOLLOWER_READS").ok().as_deref(),
        )?;

        let limits = limits_from_env()?;
        let join = parse_join(std::env::var("QUORUM_JOIN").ok().as_deref())?;
        let catch_up_timeout =
            parse_catch_up_timeout(std::env::var("QUORUM_CATCH_UP_TIMEOUT_MS").ok().as_deref())?;

        let election_timeout =
            parse_election_timeout(std::env::var("QUORUM_ELECTION_TIMEOUT_MS").ok().as_deref())?;
        let election_timeout = parse_heartbeat(
            std::env::var("QUORUM_HEARTBEAT_MS").ok().as_deref(),
            election_timeout,
        )?;

        let snapshot_threshold = parse_count(
            "QUORUM_SNAPSHOT_THRESHOLD",
            std::env::var("QUORUM_SNAPSHOT_THRESHOLD").ok().as_deref(),
            DEFAULT_SNAPSHOT_THRESHOLD,
        )?;
        let snapshot_chunk_bytes = parse_count(
            "QUORUM_SNAPSHOT_CHUNK_BYTES",
            std::env::var("QUORUM_SNAPSHOT_CHUNK_BYTES").ok().as_deref(),
            DEFAULT_SNAPSHOT_CHUNK_BYTES,
        )?;
        if snapshot_chunk_bytes == 0 {
            anyhow::bail!("QUORUM_SNAPSHOT_CHUNK_BYTES must be greater than zero");
        }
        let snapshot_retain = parse_count(
            "QUORUM_SNAPSHOT_RETAIN",
            std::env::var("QUORUM_SNAPSHOT_RETAIN").ok().as_deref(),
            DEFAULT_SNAPSHOT_RETAIN,
        )?;

        Ok(Self {
            id,
            listen_addr,
            metrics_addr,
            peers,
            storage_dir,
            read_mode,
            limits,
            join,
            catch_up_timeout,
            election_timeout,
            snapshot_threshold,
            snapshot_chunk_bytes: snapshot_chunk_bytes as usize,
            snapshot_retain,
            data: parse_data_mode(
                std::env::var("QUORUM_DATA").ok().as_deref(),
                std::env::var("QUORUM_DISK_CACHE_BYTES").ok().as_deref(),
                std::env::var("QUORUM_CHECK_DATA").ok().as_deref(),
            )?,
            max_cluster_version: parse_max_cluster_version(
                std::env::var("QUORUM_MAX_CLUSTER_VERSION").ok().as_deref(),
            )?,
        })
    }
}

/// Reads `QUORUM_CHANNEL_CAPACITY`, `QUORUM_MAX_BATCH`, `QUORUM_MAX_APPEND_BYTES` and
/// `QUORUM_MAX_LAG_BYTES`.
pub fn limits_from_env() -> anyhow::Result<Limits> {
    Ok(Limits {
        channel_capacity: parse_limit(
            "QUORUM_CHANNEL_CAPACITY",
            std::env::var("QUORUM_CHANNEL_CAPACITY").ok().as_deref(),
            DEFAULT_CHANNEL_CAPACITY,
        )?,
        max_batch: parse_limit(
            "QUORUM_MAX_BATCH",
            std::env::var("QUORUM_MAX_BATCH").ok().as_deref(),
            DEFAULT_MAX_BATCH,
        )?,
        max_append_bytes: parse_max_append_bytes(
            std::env::var("QUORUM_MAX_APPEND_BYTES").ok().as_deref(),
        )?,
        max_lag_bytes: parse_count(
            "QUORUM_MAX_LAG_BYTES",
            std::env::var("QUORUM_MAX_LAG_BYTES").ok().as_deref(),
            DEFAULT_MAX_LAG_BYTES,
        )?,
    })
}

/// Parses `QUORUM_MAX_APPEND_BYTES`: at least 1, at most [`MAX_MAX_APPEND_BYTES`].
pub fn parse_max_append_bytes(raw: Option<&str>) -> anyhow::Result<usize> {
    let bytes = parse_limit("QUORUM_MAX_APPEND_BYTES", raw, DEFAULT_MAX_APPEND_BYTES)?;
    if bytes > MAX_MAX_APPEND_BYTES {
        anyhow::bail!(
            "QUORUM_MAX_APPEND_BYTES must be at most {MAX_MAX_APPEND_BYTES} (32 MiB), got {bytes}"
        );
    }
    Ok(bytes)
}

/// Parses a size setting: a whole number of at least 1 (a queue of zero slots
/// cannot hold anything, and a batch of zero would never make progress), or the
/// default when unset.
pub fn parse_limit(name: &str, raw: Option<&str>, default: usize) -> anyhow::Result<usize> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    let value: usize = raw
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("{name} must be a whole number, got {raw:?}"))?;
    if value == 0 {
        anyhow::bail!("{name} must be at least 1");
    }
    Ok(value)
}

/// Parses `QUORUM_LOCAL_READS` and `QUORUM_FOLLOWER_READS`. Neither set means linearizable
/// reads from the leader; `true`/`1` opts in to local (possibly stale) reads, or to followers
/// answering linearizable reads; `false`/`0` explicitly asks for the default. Not both: one
/// gives up consistency for speed, the other is there to keep it.
/// Anything else is an error rather than a guess, because silently picking the
/// weaker consistency level on a typo would be the wrong way to fail.
pub fn parse_read_mode(local: Option<&str>, follower: Option<&str>) -> anyhow::Result<ReadMode> {
    let switch = |name: &str, raw: Option<&str>| {
        let Some(raw) = raw else { return Ok(false) };
        match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => anyhow::bail!("{name} must be true, false, 1 or 0, got {raw:?}"),
        }
    };
    match (
        switch("QUORUM_LOCAL_READS", local)?,
        switch("QUORUM_FOLLOWER_READS", follower)?,
    ) {
        (false, false) => Ok(ReadMode::Linearizable),
        (false, true) => Ok(ReadMode::AnyNode),
        (true, false) => Ok(ReadMode::Local),
        (true, true) => anyhow::bail!(
            "QUORUM_LOCAL_READS and QUORUM_FOLLOWER_READS cannot both be on: the first allows \
             stale reads, the second is for reads that are not"
        ),
    }
}

/// Parses `QUORUM_JOIN`. Unset or `false`/`0` is an ordinary node; `true`/`1`
/// marks a node that is being added to an existing cluster. Anything else is an
/// error: guessing wrong here would let a node that should wait to be admitted
/// start electing itself instead.
pub fn parse_join(raw: Option<&str>) -> anyhow::Result<bool> {
    parse_switch("QUORUM_JOIN", raw)
}

fn parse_switch(name: &str, raw: Option<&str>) -> anyhow::Result<bool> {
    match raw.map(|s| s.trim().to_ascii_lowercase()) {
        None => Ok(false),
        Some(value) => match value.as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => anyhow::bail!(
                "{name} must be true, false, 1 or 0, got {:?}",
                raw.unwrap_or("")
            ),
        },
    }
}

/// The least memory for parts of the data file. With less, every read would go to the disk
/// several times.
pub const MIN_DISK_CACHE_BYTES: usize = 8 << 20;

/// Parses `QUORUM_DATA`, `QUORUM_DISK_CACHE_BYTES` and `QUORUM_CHECK_DATA`. The last two are
/// checked even if they have no effect, so that a mistake shows before the data is on the disk.
pub fn parse_data_mode(
    data: Option<&str>,
    cache_bytes: Option<&str>,
    check: Option<&str>,
) -> anyhow::Result<DataMode> {
    let cache_bytes = parse_limit(
        "QUORUM_DISK_CACHE_BYTES",
        cache_bytes,
        storage::DEFAULT_CACHE_BYTES,
    )?;
    if cache_bytes < MIN_DISK_CACHE_BYTES {
        anyhow::bail!(
            "QUORUM_DISK_CACHE_BYTES must be at least {MIN_DISK_CACHE_BYTES} (8 MiB), got {cache_bytes}"
        );
    }
    let check_on_open = parse_switch("QUORUM_CHECK_DATA", check)?;
    match data.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("memory") => Ok(DataMode::Memory),
        Some("disk") => Ok(DataMode::Disk(DiskOptions {
            cache_bytes,
            check_on_open,
        })),
        Some(_) => anyhow::bail!(
            "QUORUM_DATA must be memory or disk, got {:?}",
            data.unwrap_or("")
        ),
    }
}

/// Parses a setting that is a whole number of entries (zero is allowed), falling
/// back to `default` when unset. A typo is an error, not a silent default.
pub fn parse_count(name: &str, raw: Option<&str>, default: u64) -> anyhow::Result<u64> {
    match raw {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse()
            .map_err(|_| anyhow::anyhow!("{name} must be a whole number, got {raw:?}")),
    }
}

/// Parses `QUORUM_MAX_VALUE_BYTES`, defaulting to [`DEFAULT_MAX_VALUE_BYTES`].
pub fn parse_max_value_bytes(raw: Option<&str>) -> anyhow::Result<usize> {
    let bytes = parse_count(
        "QUORUM_MAX_VALUE_BYTES",
        raw,
        DEFAULT_MAX_VALUE_BYTES as u64,
    )?;
    if bytes == 0 {
        anyhow::bail!("QUORUM_MAX_VALUE_BYTES must be greater than zero");
    }
    // Snapshots are capped well below the frame limit; one value cannot exceed that.
    if bytes > 16 * 1024 * 1024 {
        anyhow::bail!("QUORUM_MAX_VALUE_BYTES must be at most 16777216 (16 MiB)");
    }
    Ok(bytes as usize)
}

/// The shortest idle limit accepted for client sessions: shorter, and a client that is merely
/// retrying a slow request could find its session closed under it.
pub const MIN_SESSION_TIMEOUT_SECS: u64 = 60;
/// The longest: thirty days.
pub const MAX_SESSION_TIMEOUT_SECS: u64 = 30 * 24 * 60 * 60;

/// Reads `QUORUM_SESSION_TIMEOUT_SECS`.
pub fn session_timeout_from_env() -> anyhow::Result<Option<Duration>> {
    parse_session_timeout(std::env::var("QUORUM_SESSION_TIMEOUT_SECS").ok().as_deref())
}

/// Parses `QUORUM_SESSION_TIMEOUT_SECS`: how long a client session may stay unused before the
/// cluster closes it. Unset or `0` means no limit (sessions are only evicted for room).
pub fn parse_session_timeout(raw: Option<&str>) -> anyhow::Result<Option<Duration>> {
    let secs = parse_count("QUORUM_SESSION_TIMEOUT_SECS", raw, 0)?;
    if secs == 0 {
        return Ok(None);
    }
    if !(MIN_SESSION_TIMEOUT_SECS..=MAX_SESSION_TIMEOUT_SECS).contains(&secs) {
        anyhow::bail!(
            "QUORUM_SESSION_TIMEOUT_SECS must be 0 (no limit) or between \
             {MIN_SESSION_TIMEOUT_SECS} and {MAX_SESSION_TIMEOUT_SECS} (thirty days), got {secs}"
        );
    }
    Ok(Some(Duration::from_secs(secs)))
}

/// Parses `QUORUM_MAX_CLUSTER_VERSION`, defaulting to the newest this build supports. More than
/// that means the same.
pub fn parse_max_cluster_version(raw: Option<&str>) -> anyhow::Result<u32> {
    let newest = storage::CLUSTER_VERSION;
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(newest);
    };
    let max: u32 = raw.parse().map_err(|_| {
        anyhow::anyhow!("QUORUM_MAX_CLUSTER_VERSION must be a whole number, got {raw:?}")
    })?;
    Ok(max.min(newest))
}

/// Parses `QUORUM_CATCH_UP_TIMEOUT_MS`, defaulting to [`DEFAULT_CATCH_UP_TIMEOUT`].
pub fn parse_catch_up_timeout(raw: Option<&str>) -> anyhow::Result<Duration> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_CATCH_UP_TIMEOUT);
    };
    let millis: u64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("QUORUM_CATCH_UP_TIMEOUT_MS must be a whole number, got {raw:?}")
    })?;
    if millis == 0 {
        anyhow::bail!("QUORUM_CATCH_UP_TIMEOUT_MS must be greater than zero");
    }
    Ok(Duration::from_millis(millis))
}

/// Builds the API's access rules from `QUORUM_TOKENS_FILE` and
/// `QUORUM_AUTH_PROTECT_OBSERVABILITY`. Called once at startup; a mistake here stops the node,
/// because the alternative to refusing is quietly running without the protection that was asked for.
pub fn auth_from_env() -> anyhow::Result<Auth> {
    parse_auth(
        std::env::var("QUORUM_TOKENS_FILE").ok().as_deref(),
        std::env::var("QUORUM_AUTH_PROTECT_OBSERVABILITY")
            .ok()
            .as_deref(),
    )
}

/// The rules behind [`auth_from_env`], on plain values.
///
/// * No file: authentication is off.
/// * A file (it must exist, be readable and hold tokens): authentication is on.
/// * A file named but empty (`QUORUM_TOKENS_FILE=`) is an error, not "off": whoever set it
///   meant to turn authentication on.
/// * Asking to protect the observability endpoints without any tokens is an error: it could
///   only mean the tokens were forgotten.
pub fn parse_auth(file: Option<&str>, protect_observability: Option<&str>) -> anyhow::Result<Auth> {
    let protect = parse_flag("QUORUM_AUTH_PROTECT_OBSERVABILITY", protect_observability)?;
    let Some(file) = file else {
        if protect {
            anyhow::bail!(
                "QUORUM_AUTH_PROTECT_OBSERVABILITY is set but QUORUM_TOKENS_FILE is not: \
                 there are no tokens to protect anything with"
            );
        }
        return Ok(Auth::disabled());
    };
    if file.trim().is_empty() {
        anyhow::bail!(
            "QUORUM_TOKENS_FILE is set but empty; give it a path, or remove it to run \
             without authentication"
        );
    }
    Ok(Auth::load(std::path::Path::new(file.trim()))?.with_protected_observability(protect))
}

/// A true/false setting, false when unset. Anything else is an error: guessing wrong would
/// quietly change what is protected.
fn parse_flag(name: &str, raw: Option<&str>) -> anyhow::Result<bool> {
    match raw.map(|s| s.trim().to_ascii_lowercase()) {
        None => Ok(false),
        Some(value) => match value.as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => anyhow::bail!(
                "{name} must be true, false, 1 or 0, got {:?}",
                raw.unwrap_or("")
            ),
        },
    }
}

/// The HTTP API's TLS settings from `QUORUM_TLS_CERT_FILE` and `QUORUM_TLS_KEY_FILE`, loaded and
/// checked now so that a mistake stops the node at startup. `None` means plain HTTP.
pub fn tls_from_env() -> anyhow::Result<Option<ApiTls>> {
    let paths = parse_tls_paths(
        std::env::var("QUORUM_TLS_CERT_FILE").ok().as_deref(),
        std::env::var("QUORUM_TLS_KEY_FILE").ok().as_deref(),
    )?;
    match paths {
        None => Ok(None),
        Some((cert, key)) => {
            let tls = crate::tls::ServerTls::new(crate::tls::load_server_config(&cert, &key)?);
            let valid_until =
                crate::tls::pem_file_valid_until(&cert).map_or_else(|e| e, |until| until.text);
            let watch = crate::tls_reload::CertificateWatch::api(cert, key, tls.clone());
            Ok(Some(ApiTls {
                tls,
                watch,
                valid_until,
            }))
        }
    }
}

/// The HTTP API's TLS settings and the watch that replaces them when the files change.
pub struct ApiTls {
    pub tls: crate::tls::ServerTls,
    pub watch: crate::tls_reload::CertificateWatch,
    /// When the certificate in use at startup stops being valid.
    pub valid_until: String,
}

/// The peer port's TLS settings and the watch that replaces them when the files change.
pub struct PeerTlsSettings {
    pub tls: std::sync::Arc<transport::PeerTls>,
    pub watch: crate::tls_reload::CertificateWatch,
}

/// Reads `QUORUM_TLS_RELOAD_SECS`: how often certificate files are checked, `None` for never.
pub fn tls_reload_from_env() -> anyhow::Result<Option<Duration>> {
    crate::tls_reload::parse_reload_interval(
        std::env::var("QUORUM_TLS_RELOAD_SECS").ok().as_deref(),
    )
}

/// Mutual TLS for the Raft peer port, from `QUORUM_PEER_TLS_CA_FILE`, `QUORUM_PEER_TLS_CERT_FILE`
/// and `QUORUM_PEER_TLS_KEY_FILE`, loaded and checked now so that a mistake stops the node at
/// startup. `None` means the peer port is plain TCP.
///
/// The certificate must be node `node_id`'s (its `urn:quorum:node:<id>` name): with another
/// node's certificate every peer would refuse this node, so it is better not to start.
pub fn peer_tls_from_env(node_id: raft_core::NodeId) -> anyhow::Result<Option<PeerTlsSettings>> {
    let paths = parse_peer_tls_paths(
        std::env::var("QUORUM_PEER_TLS_CA_FILE").ok().as_deref(),
        std::env::var("QUORUM_PEER_TLS_CERT_FILE").ok().as_deref(),
        std::env::var("QUORUM_PEER_TLS_KEY_FILE").ok().as_deref(),
    )?;
    match paths {
        None => Ok(None),
        Some((ca, cert, key)) => {
            let tls = transport::PeerTls::from_files(&ca, &cert, &key)
                .map_err(|e| anyhow::anyhow!("peer TLS: {e}"))?;
            tls.check_node_id(node_id)
                .map_err(|e| anyhow::anyhow!("peer TLS: {e} (certificate {})", cert.display()))?;
            let tls = std::sync::Arc::new(tls);
            let watch =
                crate::tls_reload::CertificateWatch::peer(ca, cert, key, node_id, tls.clone());
            Ok(Some(PeerTlsSettings { tls, watch }))
        }
    }
}

/// The CA, certificate and key paths for peer TLS, if it is asked for.
///
/// All three or none: a node with only some of them can only be a mistake, and running the peer
/// port in the clear instead would hide it. A variable that is set but empty is also a mistake.
pub fn parse_peer_tls_paths(
    ca: Option<&str>,
    cert: Option<&str>,
    key: Option<&str>,
) -> anyhow::Result<Option<(std::path::PathBuf, std::path::PathBuf, std::path::PathBuf)>> {
    const NAMES: [&str; 3] = [
        "QUORUM_PEER_TLS_CA_FILE",
        "QUORUM_PEER_TLS_CERT_FILE",
        "QUORUM_PEER_TLS_KEY_FILE",
    ];
    let mut values = Vec::with_capacity(3);
    for (name, value) in NAMES.iter().zip([ca, cert, key]) {
        match value.map(str::trim) {
            None => values.push(None),
            Some("") => anyhow::bail!(
                "{name} is set but empty; give it a path, or remove all three QUORUM_PEER_TLS_* \
                 variables to run the peer port without TLS"
            ),
            Some(path) => values.push(Some(std::path::PathBuf::from(path))),
        }
    }
    match (values[0].take(), values[1].take(), values[2].take()) {
        (None, None, None) => Ok(None),
        (Some(ca), Some(cert), Some(key)) => Ok(Some((ca, cert, key))),
        (ca, cert, key) => {
            let missing: Vec<&str> = NAMES
                .iter()
                .zip([ca.is_none(), cert.is_none(), key.is_none()])
                .filter(|(_, missing)| *missing)
                .map(|(name, _)| *name)
                .collect();
            anyhow::bail!(
                "peer TLS needs all three of {}; {} not set",
                NAMES.join(", "),
                missing.join(" and ")
            )
        }
    }
}

/// The certificate and key paths, if TLS is asked for.
///
/// Both or neither: one without the other can only be a mistake, and quietly serving plain HTTP
/// (or failing later) would hide it. A variable that is set but empty is also a mistake.
pub fn parse_tls_paths(
    cert: Option<&str>,
    key: Option<&str>,
) -> anyhow::Result<Option<(std::path::PathBuf, std::path::PathBuf)>> {
    let non_empty = |name: &str, value: Option<&str>| -> anyhow::Result<Option<String>> {
        match value.map(str::trim) {
            None => Ok(None),
            Some("") => anyhow::bail!(
                "{name} is set but empty; give it a path, or remove it (and its pair) to serve plain HTTP"
            ),
            Some(path) => Ok(Some(path.to_string())),
        }
    };
    match (
        non_empty("QUORUM_TLS_CERT_FILE", cert)?,
        non_empty("QUORUM_TLS_KEY_FILE", key)?,
    ) {
        (None, None) => Ok(None),
        (Some(cert), Some(key)) => Ok(Some((cert.into(), key.into()))),
        (Some(_), None) => anyhow::bail!(
            "QUORUM_TLS_CERT_FILE is set but QUORUM_TLS_KEY_FILE is not; TLS needs both"
        ),
        (None, Some(_)) => anyhow::bail!(
            "QUORUM_TLS_KEY_FILE is set but QUORUM_TLS_CERT_FILE is not; TLS needs both"
        ),
    }
}

/// Parses `QUORUM_ELECTION_TIMEOUT_MS`, defaulting to [`DEFAULT_ELECTION_TIMEOUT`].
///
/// Below 50 ms the heartbeat (a quarter of it) would be a few milliseconds, which no network or
/// scheduler can keep; above a minute a dead leader would go unreplaced for far too long.
pub fn parse_election_timeout(raw: Option<&str>) -> anyhow::Result<ElectionTimeoutConfig> {
    let Some(raw) = raw else {
        return Ok(ElectionTimeoutConfig::from_min(DEFAULT_ELECTION_TIMEOUT));
    };
    let millis: u64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("QUORUM_ELECTION_TIMEOUT_MS must be a whole number, got {raw:?}")
    })?;
    if !(50..=60_000).contains(&millis) {
        anyhow::bail!("QUORUM_ELECTION_TIMEOUT_MS must be between 50 and 60000, got {millis}");
    }
    Ok(ElectionTimeoutConfig::from_min(Duration::from_millis(
        millis,
    )))
}

/// Applies `QUORUM_HEARTBEAT_MS` to the election timing; unset keeps a quarter of the timeout.
///
/// At most half the shortest election timeout, so a follower hears from a healthy leader at least
/// twice before it could give up on it; at least 10 ms, which a network and scheduler can keep.
/// More often than the default costs messages and wakeups; less often makes a lost heartbeat
/// likelier to cost an election, and makes linearizable reads (which wait for a heartbeat round)
/// no slower, since a read starts its own round.
pub fn parse_heartbeat(
    raw: Option<&str>,
    election: ElectionTimeoutConfig,
) -> anyhow::Result<ElectionTimeoutConfig> {
    let Some(raw) = raw else {
        return Ok(election);
    };
    let millis: u64 = raw
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("QUORUM_HEARTBEAT_MS must be a whole number, got {raw:?}"))?;
    let half = election.min.as_millis() as u64 / 2;
    if millis < 10 || millis > half {
        anyhow::bail!(
            "QUORUM_HEARTBEAT_MS must be between 10 and {half} (half the election timeout of {} ms, \
             so a follower hears from its leader at least twice before giving up on it), got {millis}",
            election.min.as_millis()
        );
    }
    Ok(election.with_heartbeat(Duration::from_millis(millis)))
}

/// Reads `QUORUM_REQUEST_TIMEOUT_MS` (milliseconds), defaulting to
/// [`DEFAULT_REQUEST_TIMEOUT`].
pub fn request_timeout_from_env() -> anyhow::Result<Duration> {
    parse_request_timeout(std::env::var("QUORUM_REQUEST_TIMEOUT_MS").ok().as_deref())
}

/// The parsing half of [`request_timeout_from_env`], separate so it can be
/// tested without touching the process environment.
pub fn parse_request_timeout(raw: Option<&str>) -> anyhow::Result<Duration> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_REQUEST_TIMEOUT);
    };
    let millis: u64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("QUORUM_REQUEST_TIMEOUT_MS must be a whole number, got {raw:?}")
    })?;
    if millis == 0 {
        anyhow::bail!("QUORUM_REQUEST_TIMEOUT_MS must be greater than zero");
    }
    Ok(Duration::from_millis(millis))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token_file(tag: &str, text: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("quorum-cfg-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tokens.txt");
        std::fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn without_a_token_file_authentication_is_off() {
        let auth = parse_auth(None, None).unwrap();
        assert!(!auth.enabled());
        assert!(!parse_auth(None, Some("false")).unwrap().enabled());
    }

    #[test]
    fn a_token_file_turns_authentication_on_and_the_flag_protects_observability() {
        let path = token_file("on", "admin admin-token-0123456789abcdef\n");
        let path = path.to_str().unwrap();
        let auth = parse_auth(Some(path), None).unwrap();
        assert!(auth.enabled() && !auth.protects_observability());
        let auth = parse_auth(Some(path), Some(" TRUE ")).unwrap();
        assert!(auth.enabled() && auth.protects_observability());
    }

    #[test]
    fn authentication_never_ends_up_off_by_accident() {
        // Protection asked for, no tokens given.
        assert!(parse_auth(None, Some("true")).is_err());
        // The variable is set but empty.
        for empty in ["", "   "] {
            let error = parse_auth(Some(empty), None).unwrap_err().to_string();
            assert!(error.contains("QUORUM_TOKENS_FILE"), "{error}");
        }
        // The file is missing, or holds no tokens.
        assert!(parse_auth(Some("/no/such/tokens.txt"), None).is_err());
        let empty = token_file("empty", "# nothing here\n");
        assert!(parse_auth(Some(empty.to_str().unwrap()), None).is_err());
        // The flag is not a guess.
        let ok = token_file("flag", "read read-token-0123456789abcdef\n");
        let ok = ok.to_str().unwrap();
        for bad in ["", "yes", "maybe", "2"] {
            assert!(parse_auth(Some(ok), Some(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn tls_needs_both_files_or_neither() {
        assert_eq!(parse_tls_paths(None, None).unwrap(), None);
        let (cert, key) = parse_tls_paths(Some(" c.pem "), Some("k.pem"))
            .unwrap()
            .unwrap();
        assert_eq!((cert, key), ("c.pem".into(), "k.pem".into()));
        let e = parse_tls_paths(Some("c.pem"), None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("QUORUM_TLS_KEY_FILE"), "{e}");
        let e = parse_tls_paths(None, Some("k.pem"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("QUORUM_TLS_CERT_FILE"), "{e}");
    }

    #[test]
    fn a_tls_variable_that_is_set_but_empty_is_an_error_not_plain_http() {
        for (cert, key) in [
            (Some(""), Some("k.pem")),
            (Some("c.pem"), Some("  ")),
            (Some(""), None),
            (None, Some("")),
        ] {
            let e = parse_tls_paths(cert, key).unwrap_err().to_string();
            assert!(e.contains("set but empty"), "{cert:?} {key:?}: {e}");
        }
    }

    #[test]
    fn peer_tls_needs_all_three_files_or_none() {
        assert_eq!(parse_peer_tls_paths(None, None, None).unwrap(), None);
        let (ca, cert, key) = parse_peer_tls_paths(Some(" ca.pem "), Some("c.pem"), Some("k.pem"))
            .unwrap()
            .unwrap();
        assert_eq!(
            (ca, cert, key),
            ("ca.pem".into(), "c.pem".into(), "k.pem".into())
        );
        let e = parse_peer_tls_paths(Some("ca.pem"), Some("c.pem"), None)
            .unwrap_err()
            .to_string();
        assert!(e.contains("QUORUM_PEER_TLS_KEY_FILE not set"), "{e}");
        let e = parse_peer_tls_paths(None, Some("c.pem"), None)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("QUORUM_PEER_TLS_CA_FILE and QUORUM_PEER_TLS_KEY_FILE not set"),
            "{e}"
        );
    }

    #[test]
    fn a_peer_tls_variable_that_is_set_but_empty_is_an_error_not_plain_tcp() {
        for (ca, cert, key) in [
            (Some(""), Some("c.pem"), Some("k.pem")),
            (Some("ca.pem"), Some(" "), Some("k.pem")),
            (None, None, Some("")),
        ] {
            let e = parse_peer_tls_paths(ca, cert, key).unwrap_err().to_string();
            assert!(e.contains("set but empty"), "{ca:?} {cert:?} {key:?}: {e}");
        }
    }

    #[test]
    fn election_timeout_defaults_to_one_second_up_to_two() {
        let cfg = parse_election_timeout(None).unwrap();
        assert_eq!(cfg.min, Duration::from_millis(1000));
        assert_eq!(cfg.max, Duration::from_millis(2000));
        assert_eq!(cfg.heartbeat_interval(), Duration::from_millis(250));
    }

    #[test]
    fn the_heartbeat_can_be_set_between_ten_ms_and_half_the_election_timeout() {
        let election = parse_election_timeout(Some("1000")).unwrap();
        assert_eq!(
            parse_heartbeat(None, election)
                .unwrap()
                .heartbeat_interval(),
            Duration::from_millis(250),
            "unset keeps a quarter"
        );
        let cfg = parse_heartbeat(Some(" 100 "), election).unwrap();
        assert_eq!(cfg.heartbeat_interval(), Duration::from_millis(100));
        assert_eq!(cfg.min, Duration::from_millis(1000));
        assert!(parse_heartbeat(Some("10"), election).is_ok());
        assert!(parse_heartbeat(Some("500"), election).is_ok());
        for bad in ["9", "501", "0", "-5", "fast", ""] {
            let e = parse_heartbeat(Some(bad), election)
                .unwrap_err()
                .to_string();
            assert!(e.contains("QUORUM_HEARTBEAT_MS"), "{bad:?}: {e}");
        }
        let e = parse_heartbeat(Some("501"), election)
            .unwrap_err()
            .to_string();
        assert!(e.contains("between 10 and 500"), "{e}");
    }

    #[test]
    fn election_timeout_parses_milliseconds_and_trims() {
        let cfg = parse_election_timeout(Some(" 400 ")).unwrap();
        assert_eq!(cfg.min, Duration::from_millis(400));
        assert_eq!(cfg.max, Duration::from_millis(800));
    }

    #[test]
    fn election_timeout_rejects_nonsense_and_out_of_range_values() {
        for bad in ["", "soon", "-5", "1.5", "0", "49", "60001", "99999999"] {
            assert!(parse_election_timeout(Some(bad)).is_err(), "{bad:?}");
        }
        // The limits themselves are allowed.
        assert!(parse_election_timeout(Some("50")).is_ok());
        assert!(parse_election_timeout(Some("60000")).is_ok());
    }

    #[test]
    fn request_timeout_defaults_when_unset() {
        assert_eq!(
            parse_request_timeout(None).unwrap(),
            DEFAULT_REQUEST_TIMEOUT
        );
    }

    #[test]
    fn request_timeout_parses_milliseconds() {
        assert_eq!(
            parse_request_timeout(Some("1500")).unwrap(),
            Duration::from_millis(1500)
        );
        assert_eq!(
            parse_request_timeout(Some(" 250 ")).unwrap(),
            Duration::from_millis(250)
        );
    }

    #[test]
    fn request_timeout_rejects_zero_and_garbage() {
        assert!(parse_request_timeout(Some("0")).is_err());
        assert!(parse_request_timeout(Some("soon")).is_err());
        assert!(parse_request_timeout(Some("-5")).is_err());
        assert!(parse_request_timeout(Some("")).is_err());
    }

    #[test]
    fn reads_are_linearizable_unless_local_reads_are_requested() {
        assert_eq!(parse_read_mode(None, None).unwrap(), ReadMode::Linearizable);
        assert_eq!(
            parse_read_mode(Some("false"), None).unwrap(),
            ReadMode::Linearizable
        );
        assert_eq!(
            parse_read_mode(Some("0"), None).unwrap(),
            ReadMode::Linearizable
        );
    }

    #[test]
    fn local_reads_must_be_asked_for_explicitly() {
        assert_eq!(
            parse_read_mode(Some("true"), None).unwrap(),
            ReadMode::Local
        );
        assert_eq!(
            parse_read_mode(Some(" TRUE "), None).unwrap(),
            ReadMode::Local
        );
        assert_eq!(parse_read_mode(Some("1"), None).unwrap(), ReadMode::Local);
    }

    #[test]
    fn followers_answer_reads_only_when_asked_to_and_never_stale_ones() {
        let mode = |local, follower| parse_read_mode(local, follower);
        assert_eq!(mode(None, Some("true")).unwrap(), ReadMode::AnyNode);
        assert_eq!(mode(Some("0"), Some("1")).unwrap(), ReadMode::AnyNode);
        assert_eq!(mode(None, Some("false")).unwrap(), ReadMode::Linearizable);
        assert_eq!(mode(Some("1"), Some("0")).unwrap(), ReadMode::Local);
        assert!(mode(Some("1"), Some("1")).is_err());
        let error = mode(None, Some("yes")).unwrap_err().to_string();
        assert!(error.contains("QUORUM_FOLLOWER_READS"), "{error}");
    }

    #[test]
    fn a_typo_in_the_read_mode_is_an_error_not_a_silent_downgrade() {
        assert!(parse_read_mode(Some("ture"), None).is_err());
        assert!(parse_read_mode(Some(""), None).is_err());
        assert!(parse_read_mode(Some("yes"), None).is_err());
    }

    #[test]
    fn limits_default_when_unset() {
        assert_eq!(parse_limit("X", None, 1024).unwrap(), 1024);
        assert_eq!(Limits::default().channel_capacity, DEFAULT_CHANNEL_CAPACITY);
        assert_eq!(Limits::default().max_batch, DEFAULT_MAX_BATCH);
    }

    #[test]
    fn limits_parse_whole_numbers() {
        assert_eq!(parse_limit("X", Some("64"), 1024).unwrap(), 64);
        assert_eq!(parse_limit("X", Some(" 7 "), 1024).unwrap(), 7);
    }

    #[test]
    fn a_limit_of_zero_or_garbage_is_rejected() {
        assert!(parse_limit("X", Some("0"), 1024).is_err());
        assert!(parse_limit("X", Some("many"), 1024).is_err());
        assert!(parse_limit("X", Some("-3"), 1024).is_err());
        assert!(parse_limit("X", Some(""), 1024).is_err());
    }

    #[test]
    fn the_session_timeout_is_checked() {
        assert_eq!(parse_session_timeout(None).unwrap(), None);
        assert_eq!(parse_session_timeout(Some("0")).unwrap(), None);
        assert_eq!(
            parse_session_timeout(Some(" 3600 ")).unwrap(),
            Some(Duration::from_secs(3600))
        );
        assert!(parse_session_timeout(Some("60")).unwrap().is_some());
        assert!(parse_session_timeout(Some("2592000")).unwrap().is_some());
        for bad in ["59", "1", "2592001", "-5", "hour"] {
            let e = parse_session_timeout(Some(bad)).unwrap_err().to_string();
            assert!(e.contains("QUORUM_SESSION_TIMEOUT_SECS"), "{bad}: {e}");
        }
    }

    #[test]
    fn the_log_kept_for_a_silent_member_is_limited_by_default() {
        assert_eq!(Limits::default().max_lag_bytes, 64 * 1024 * 1024);
    }

    #[test]
    fn the_message_size_limit_is_checked() {
        assert_eq!(parse_max_append_bytes(None).unwrap(), 1024 * 1024);
        assert_eq!(parse_max_append_bytes(Some("4096")).unwrap(), 4096);
        assert_eq!(
            parse_max_append_bytes(Some("33554432")).unwrap(),
            MAX_MAX_APPEND_BYTES
        );
        for bad in ["0", "33554433", "lots"] {
            let message = parse_max_append_bytes(Some(bad)).unwrap_err().to_string();
            assert!(message.contains("QUORUM_MAX_APPEND_BYTES"), "{message}");
        }
    }

    #[test]
    fn a_rejected_limit_names_the_setting() {
        let message = parse_limit("QUORUM_MAX_BATCH", Some("0"), 128)
            .unwrap_err()
            .to_string();
        assert!(message.contains("QUORUM_MAX_BATCH"), "{message}");
    }

    #[test]
    fn join_is_off_unless_asked_for() {
        assert!(!parse_join(None).unwrap());
        assert!(!parse_join(Some("false")).unwrap());
        assert!(!parse_join(Some("0")).unwrap());
        assert!(parse_join(Some("true")).unwrap());
        assert!(parse_join(Some(" TRUE ")).unwrap());
        assert!(parse_join(Some("1")).unwrap());
    }

    #[test]
    fn a_typo_in_join_is_an_error_not_a_guess() {
        assert!(parse_join(Some("yes")).is_err());
        assert!(parse_join(Some("")).is_err());
        assert!(parse_join(Some("ture")).is_err());
    }

    #[test]
    fn the_cluster_version_is_the_newest_unless_it_is_held_back() {
        let newest = storage::CLUSTER_VERSION;
        assert_eq!(parse_max_cluster_version(None).unwrap(), newest);
        assert_eq!(parse_max_cluster_version(Some("")).unwrap(), newest);
        assert_eq!(parse_max_cluster_version(Some(" 0 ")).unwrap(), 0);
        // Left over from a newer build that this node went back from.
        assert_eq!(parse_max_cluster_version(Some("99")).unwrap(), newest);
        assert!(parse_max_cluster_version(Some("-1")).is_err());
        assert!(parse_max_cluster_version(Some("latest")).is_err());
    }

    #[test]
    fn catch_up_timeout_defaults_parses_and_rejects_nonsense() {
        assert_eq!(
            parse_catch_up_timeout(None).unwrap(),
            DEFAULT_CATCH_UP_TIMEOUT
        );
        assert_eq!(
            parse_catch_up_timeout(Some("1500")).unwrap(),
            Duration::from_millis(1500)
        );
        assert!(parse_catch_up_timeout(Some("0")).is_err());
        assert!(parse_catch_up_timeout(Some("soon")).is_err());
    }

    fn config_with(join: bool) -> NodeConfig {
        NodeConfig {
            id: 4,
            listen_addr: "node4:7000".to_string(),
            metrics_addr: String::new(),
            peers: [(1, "node1:7000".to_string()), (2, "node2:7000".to_string())].into(),
            storage_dir: PathBuf::new(),
            read_mode: ReadMode::Linearizable,
            limits: Limits::default(),
            join,
            catch_up_timeout: DEFAULT_CATCH_UP_TIMEOUT,
            election_timeout: ElectionTimeoutConfig::default(),
            snapshot_threshold: 0,
            snapshot_chunk_bytes: DEFAULT_SNAPSHOT_CHUNK_BYTES as usize,
            snapshot_retain: DEFAULT_SNAPSHOT_RETAIN,
            data: DataMode::Memory,
            max_cluster_version: 0,
        }
    }

    #[test]
    fn an_ordinary_node_starts_as_a_member_of_its_own_cluster() {
        let members = config_with(false).base_membership();
        assert_eq!(members.ids().collect::<Vec<_>>(), vec![1, 2, 4]);
    }

    #[test]
    fn a_joining_node_starts_outside_the_cluster_it_is_joining() {
        let members = config_with(true).base_membership();
        assert_eq!(members.ids().collect::<Vec<_>>(), vec![1, 2]);
        assert!(
            !members.contains(4),
            "it must not vote until the log says so"
        );
    }

    #[test]
    fn snapshots_are_on_by_default_and_zero_turns_them_off() {
        assert_eq!(
            parse_count("X", None, DEFAULT_SNAPSHOT_THRESHOLD).unwrap(),
            10_000,
            "snapshots are on unless switched off"
        );
        assert_eq!(parse_count("X", Some("500"), 10_000).unwrap(), 500);
        assert_eq!(
            parse_count("X", Some(" 0 "), 10_000).unwrap(),
            0,
            "zero is a real setting"
        );
        assert_eq!(
            parse_count("X", None, DEFAULT_SNAPSHOT_RETAIN).unwrap(),
            1000
        );
        assert_eq!(DEFAULT_SNAPSHOT_CHUNK_BYTES, 65_536);
    }

    #[test]
    fn a_typo_in_a_snapshot_setting_names_the_setting() {
        let error = parse_count("QUORUM_SNAPSHOT_THRESHOLD", Some("lots"), 0).unwrap_err();
        assert!(
            error.to_string().contains("QUORUM_SNAPSHOT_THRESHOLD"),
            "{error}"
        );
        assert!(parse_count("X", Some("-3"), 0).is_err());
    }

    #[test]
    fn the_value_limit_defaults_to_one_mebibyte_and_rejects_nonsense() {
        assert_eq!(parse_max_value_bytes(None).unwrap(), 1024 * 1024);
        assert_eq!(parse_max_value_bytes(Some("4096")).unwrap(), 4096);
        assert!(parse_max_value_bytes(Some("0")).is_err());
        assert!(parse_max_value_bytes(Some("big")).is_err());
        assert!(parse_max_value_bytes(Some("16777217")).is_err());
        assert_eq!(
            parse_max_value_bytes(Some("16777216")).unwrap(),
            16 * 1024 * 1024
        );
    }

    #[test]
    fn the_data_is_in_memory_unless_the_disk_is_asked_for() {
        assert_eq!(parse_data_mode(None, None, None).unwrap(), DataMode::Memory);
        let memory = parse_data_mode(Some("Memory"), None, None).unwrap();
        assert_eq!(memory, DataMode::Memory);
        let disk = parse_data_mode(Some(" disk "), None, None).unwrap();
        assert_eq!(disk, DataMode::Disk(DiskOptions::default()));
        let disk = parse_data_mode(Some("disk"), Some("16777216"), Some("true")).unwrap();
        let expected = DiskOptions {
            cache_bytes: 16 << 20,
            check_on_open: true,
        };
        assert_eq!(disk, DataMode::Disk(expected));
    }

    #[test]
    fn mistakes_in_the_data_settings_are_refused() {
        for (data, cache, check, name) in [
            (Some("disc"), None, None, "QUORUM_DATA"),
            (Some(""), None, None, "QUORUM_DATA"),
            (None, Some("1000"), None, "QUORUM_DISK_CACHE_BYTES"),
            (None, Some("64MB"), None, "QUORUM_DISK_CACHE_BYTES"),
            (Some("disk"), None, Some("maybe"), "QUORUM_CHECK_DATA"),
        ] {
            let error = parse_data_mode(data, cache, check).unwrap_err().to_string();
            assert!(error.contains(name), "{error}");
        }
    }
}
