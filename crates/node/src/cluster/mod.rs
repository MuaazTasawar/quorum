//! The cluster task: the single owner of all Raft state on a node.
//!
//! `Cluster` holds every piece of consensus state and runs one event loop
//! ([`Cluster::run`]); everything else talks to it through bounded channels. The
//! loop and the struct live here; the handlers are split by concern:
//!
//! | module | what |
//! |---|---|
//! | `types` | public request / result / status types |
//! | `rpc` | inbound RPC dispatch, sending to peers |
//! | `election` | pre-vote, elections, check-quorum, stepping down |
//! | `replication` | AppendEntries from the leader, WAL, commit and apply |
//! | `requests` | client writes (group commit, backpressure) and reads (ReadIndex) |
//! | `snapshot` | snapshots, log compaction, InstallSnapshot |
//! | `membership` | membership changes, learners, peer connections |
//! | `status` | the published `ClusterSnapshot` |
//! | `versions` | the cluster version: what may be used while nodes are upgraded |

use raft_core::{
    accept_leader_term, advance_commit_index, apply_snapshot_installed, build_append_entries,
    choose_transfer_target, handle_append_entries, handle_append_entries_response, handle_pre_vote,
    handle_request_vote, start_election, ChunkOutcome, ConfigChange, ConfigHistory,
    ElectionTimeoutConfig, InstallSnapshotRequest, InstallSnapshotResponse, LeaderState, Log,
    LogEntry, Membership, NodeId, PersistentState, PreVoteRequest, PreVoteResponse,
    ReadIndexRequest, ReadIndexResponse, RequestVoteResponse, Role, RpcMessage, SnapshotAssembler,
    SnapshotSender, Term, TimeoutNowRequest, VolatileState, VoteTally,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use storage::{ApplyOutcome, Command, KvStore, Persistence, Recovered};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

use crate::config::{NodeConfig, ReadMode};
use crate::metrics::Histogram;

mod backup;
mod election;
mod expiry;
mod follower_reads;
mod jobs;
mod membership;
mod replication;
mod requests;
mod rpc;
mod snapshot;
mod status;
mod types;
mod versions;

#[cfg(test)]
mod tests;

pub use backup::{BackupFile, BackupReply, ClientBackup};
pub use types::{
    AdminRejection, AdminResult, ClientAdmin, ClientCommand, ClientCommandResult, ClientQuery,
    ClusterHandle, ClusterSnapshot, MembershipChange, PeerConnector, PeerSnapshot, QueryResult,
    Read,
};

/// Takes `first` plus whatever else is already waiting in `queue`, up to `max`
/// items in all, without ever waiting for more. Requests that arrive together are
/// handled together, so they share one disk sync and one round of replication.
/// Under light load the batch is a single item and nothing is delayed; under heavy
/// load batches grow by themselves.
fn collect_batch<T>(first: T, queue: &mut mpsc::Receiver<T>, max: usize) -> Vec<T> {
    let mut batch = Vec::with_capacity(max.min(16));
    batch.push(first);
    while batch.len() < max {
        match queue.try_recv() {
            Ok(item) => batch.push(item),
            Err(_) => break,
        }
    }
    batch
}

/// Durable storage is the guarantee behind every acknowledgement and vote this
/// node sends. If a write to it fails we can no longer honour that guarantee, and
/// in-memory state has already moved ahead of the disk, so the only safe response
/// is fail-stop: crash and let the node recover from what is really on disk.
/// (Raft tolerates crashed nodes; it does not tolerate a node that acknowledges
/// entries, or grants votes, that it has not durably recorded.)
fn persist_must<T, E: std::fmt::Display>(result: Result<T, E>, what: &str) -> T {
    match result {
        Ok(value) => value,
        Err(e) => {
            error!(error = %e, operation = what, "durable write failed - halting node");
            panic!("fatal: durable write ({what}) failed: {e}");
        }
    }
}

/// A read that is waiting for the leader to prove it is still the leader.
struct PendingRead {
    read: Read,
    respond_to: oneshot::Sender<QueryResult>,
    /// The log index the state machine must have applied before this read may
    /// be answered: the commit index when the read arrived, but never lower than
    /// this leader's own first (no-op) entry, because until that entry commits
    /// the leader cannot be sure its commit index reflects everything committed
    /// under earlier leaders.
    read_index: u64,
    /// The first heartbeat round that began after the read arrived. A majority
    /// answering this round (or a later one) proves leadership at a moment no
    /// earlier than the read's arrival.
    required_seq: u64,
}

/// The one membership change this leader has in flight.
struct PendingAdmin {
    respond_to: oneshot::Sender<AdminResult>,
    stage: AdminStage,
}

/// How much of the data a joining node has: the log it holds, and before that the snapshot it is
/// being sent (which one, and how many bytes of it). Later is greater.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct LearnerProgress {
    matched: u64,
    snapshot: (u64, u64),
}

enum AdminStage {
    /// The node being added is a learner: it receives the log, but nothing counts
    /// its acknowledgements. It is promoted once its match index reaches the
    /// leader's commit index, so that adding it can never leave the cluster one
    /// slow disk away from losing its majority.
    CatchingUp {
        id: NodeId,
        addr: String,
        deadline: Instant,
        /// How far it was when `deadline` was set; see `Cluster::learner_progress`.
        progress: LearnerProgress,
    },
    /// The configuration entry is in the log and in effect; waiting for it to be
    /// committed and applied.
    Committing { index: u64, removes_self: bool },
}

/// The change a log entry carries, if it carries one.
fn config_change_of(command: &[u8]) -> Option<ConfigChange> {
    Command::decode(command)
        .ok()
        .and_then(|c| c.config_change())
}

/// A leader handing leadership over before it stops (Raft dissertation §3.10).
struct Handover {
    /// The follower that is to take over.
    target: NodeId,
    started: Instant,
    /// Past this, the node stops anyway: the cluster then elects a leader the usual way.
    deadline: Instant,
    /// `TimeoutNow` has gone to `target`.
    told: bool,
}

/// An in-progress pre-vote round: the term this node WOULD use, and the answers
/// collected so far. Nothing here is persisted or visible to peers as a term
/// change; if the round fails it simply evaporates.
struct PreVoteRound {
    term: Term,
    tally: VoteTally,
}

/// Sizes that matter once the data is on the disk. Fixed, except in tests.
struct DiskLimits {
    /// Take a checkpoint once this much is held in memory for the next one.
    checkpoint_bytes: usize,
    /// Or once this much time has passed since the last one, if anything changed.
    checkpoint_every: std::time::Duration,
    /// Apply nothing more while this much is, and a checkpoint is being written.
    max_unsaved_bytes: usize,
    /// Keep no more than this much of the log behind the newest checkpoint.
    retain_log_bytes: u64,
    /// Once the log takes more memory than this, because it is kept for another node, its oldest
    /// entries are moved to files...
    log_memory_bytes: u64,
    /// ... of about this size.
    stored_log_bytes: u64,
    /// The largest snapshot that is sent.
    max_snapshot_bytes: u64,
}

impl Default for DiskLimits {
    fn default() -> Self {
        Self {
            checkpoint_bytes: storage::CHECKPOINT_BYTES,
            checkpoint_every: std::time::Duration::from_secs(60),
            max_unsaved_bytes: storage::MAX_UNSAVED_BYTES,
            retain_log_bytes: storage::CHECKPOINT_BYTES as u64 / 2,
            // More than what is not in a checkpoint yet and what is kept behind one.
            log_memory_bytes: storage::CHECKPOINT_BYTES as u64 * 3,
            stored_log_bytes: storage::CHECKPOINT_BYTES as u64,
            max_snapshot_bytes: raft_core::MAX_SNAPSHOT_BYTES,
        }
    }
}

pub struct Cluster {
    disk_limits: DiskLimits,
    /// One more reference for each read that is waiting for the disk.
    disk_reads: Arc<()>,
    /// The size of the data file at the last checkpoint.
    data_file_bytes: u64,
    /// When that was, or when the node started.
    last_checkpoint: std::time::Instant,
    config: NodeConfig,
    persistent: PersistentState,
    volatile: VolatileState,
    leader_state: LeaderState,
    vote_tally: Option<VoteTally>,
    pre_vote: Option<PreVoteRound>,
    log: Log,
    persistence: Persistence,
    kv_store: KvStore,
    election_timeout: ElectionTimeoutConfig,
    election_deadline: Instant,
    known_leader: Option<NodeId>,
    peer_outboxes: HashMap<NodeId, mpsc::Sender<RpcMessage>>,
    inbox_rx: mpsc::Receiver<(NodeId, RpcMessage)>,
    command_rx: mpsc::Receiver<ClientCommand>,
    query_rx: mpsc::Receiver<ClientQuery>,
    admin_rx: mpsc::Receiver<ClientAdmin>,
    backup_rx: mpsc::Receiver<ClientBackup>,
    /// Every configuration entry in the log, on top of the bootstrap membership.
    /// The log is the source of truth for who is in the cluster.
    history: ConfigHistory,
    /// `history.current()`, cached: who votes right now. A change is in effect from
    /// the moment its entry is appended, long before it commits.
    membership: Membership,
    /// Leader only: nodes being caught up before they are admitted.
    learners: BTreeMap<NodeId, String>,
    /// The membership change this leader is working through, if any.
    pending_admin: Option<PendingAdmin>,
    connector: PeerConnector,
    /// Snapshots taken since this process started.
    snapshots_taken: u64,
    /// Snapshots received from a leader and installed since this process started.
    snapshots_installed: u64,
    elections_started: u64,
    leader_elections_won: u64,
    leadership_lost: u64,
    wal_append: Histogram,
    snapshot_write: Histogram,
    /// Leader only: the snapshot being sent to each follower that needs one, and how
    /// far it has got.
    snapshot_sends: HashMap<NodeId, SnapshotSender>,
    /// The snapshot file's bytes while any transfer is using them, shared by every
    /// follower being sent that snapshot. Dropped once no transfer needs it.
    snapshot_cache: Option<(u64, Term, Arc<storage::SnapshotFile>)>,
    /// Leader only: members that stopped answering while holding back more log than
    /// `Limits::max_lag_bytes`. The log is trimmed without waiting for them.
    log_given_up: std::collections::HashSet<NodeId>,
    /// Leader only: members that answer, but have fallen so far behind that the snapshot is
    /// less to send than the log. The log is trimmed past them so that they are sent it.
    outrun: std::collections::HashSet<NodeId>,
    /// How often that has happened to each member since this node started.
    outrun_total: HashMap<NodeId, u64>,
    /// The snapshot file is being read, to send it.
    loading_snapshot: bool,
    /// Follower only: the snapshot being received.
    incoming_snapshot: Option<snapshot::Incoming>,
    /// Follower only: the snapshot that was received in full and is being made ready.
    installing: Option<snapshot::Installing>,
    /// A snapshot of this node's own state, or a checkpoint, is being written; `kv_store` is
    /// frozen meanwhile.
    taking_snapshot: bool,
    /// The backup being taken for a client; `kv_store` is frozen while it is written.
    backups: backup::Backups,
    /// A shorter log file is being written; the log is still appended to as usual.
    trimming_log: bool,
    /// The oldest log entries in memory are being written to a file (see `store_kept_log`).
    storing_log: bool,
    /// Not before this, after a failure to do that.
    store_retry_at: Option<std::time::Instant>,
    /// After a failure to write one, do not try again before this.
    trim_retry_at: Option<std::time::Instant>,
    /// Work in proportion to the size of the state, done away from the event loop.
    jobs: jobs::Jobs,
    /// After a failed snapshot, do not try again until this many entries are applied,
    /// so a full disk is not retried (and logged) on every event.
    snapshot_retry_after: u64,
    /// Outbound messages discarded because a peer's queue was full.
    dropped_messages: u64,
    pending_commands: HashMap<u64, oneshot::Sender<ClientCommandResult>>,
    pending_reads: Vec<PendingRead>,
    /// Reads waiting on this node while it is not the leader.
    follower_reads: follower_reads::FollowerReads,
    /// Leader only: followers waiting to be told the commit index, for reads of theirs.
    remote_reads: HashMap<NodeId, follower_reads::RemoteRead>,
    /// Numbers every AppendEntries broadcast this node sends. Never reset, so a
    /// round number is never reused across leaderships of the same node.
    heartbeat_seq: u64,
    /// Index of the no-op this node appended when it last became leader.
    noop_index: u64,
    /// Leader only: the entry last logged to remove expired keys.
    expiring: Option<expiry::Expiring>,
    /// What every node that connected to this one said it supports.
    announced: HashMap<NodeId, versions::Announced>,
    /// Leader only: the entry last logged to raise the cluster version.
    raising: Option<u64>,
    snapshot_tx: watch::Sender<ClusterSnapshot>,
    /// Set once the node has been asked to stop while leading.
    handover: Option<Handover>,
}

impl Cluster {
    /// Builds a node from what was recovered off disk: the log, plus the
    /// `current_term` / `voted_for` it had before it last stopped. Starting from
    /// the recovered term and vote (rather than from zero) is what stops a
    /// restarted node from voting twice in a term it already voted in.
    ///
    /// The cluster's membership is rebuilt from the log (on top of the bootstrap
    /// membership in `config`), and `connector` is how the node dials any member
    /// it learns about that it has no connection to yet.
    pub fn new(
        config: NodeConfig,
        recovered: Recovered,
        peer_outboxes: HashMap<NodeId, mpsc::Sender<RpcMessage>>,
        inbox_rx: mpsc::Receiver<(NodeId, RpcMessage)>,
        connector: PeerConnector,
    ) -> (Self, ClusterHandle) {
        let Recovered {
            persistence,
            hard_state: persistent,
            state: kv_store,
            snapshot,
            entries,
            ..
        } = recovered;

        // A node that has a snapshot starts from it: the state machine as it was,
        // the log's starting point, and the membership at that point. The latter
        // replaces the bootstrap membership from the environment, because the log
        // entries that produced it are gone. Only the entries AFTER the snapshot
        // are replayed on top.
        let (base_index, base_term, base_membership) = match snapshot {
            Some(metadata) => (
                metadata.last_included_index,
                metadata.last_included_term,
                metadata.membership,
            ),
            None => (0, 0, config.base_membership()),
        };
        let mut history = ConfigHistory::new(base_membership);
        for entry in &entries {
            if let Some(change) = config_change_of(&entry.command) {
                history.record(entry.index, change);
            }
        }
        let membership = history.current();
        let log = Log::from_parts(base_index, base_term, entries);
        let mut volatile = VolatileState::new();
        // Everything a snapshot covers was committed and applied before it was taken.
        volatile.commit_index = base_index;
        volatile.last_applied = base_index;
        let capacity = config.limits.channel_capacity;
        let (command_tx, command_rx) = mpsc::channel(capacity);
        let (query_tx, query_rx) = mpsc::channel(capacity);
        let (admin_tx, admin_rx) = mpsc::channel(capacity);
        let (backup_tx, backup_rx) = mpsc::channel(capacity);
        let election_timeout = config.election_timeout;
        let election_deadline = Instant::now() + election_timeout.random_timeout();

        let (snapshot_tx, snapshot_rx) = watch::channel(ClusterSnapshot {
            node_id: config.id,
            role: "Follower".to_string(),
            current_term: persistent.current_term,
            commit_index: base_index,
            last_applied: base_index,
            log_len: log.last_index(),
            leader_hint: None,
            wal_syncs: persistence.wal_sync_count(),
            dropped_messages: 0,
            members: membership.ids().collect(),
            learners: Vec::new(),
            snapshot_index: base_index,
            log_base: base_index,
            snapshots_taken: 0,
            snapshots_installed: 0,
            ..ClusterSnapshot::default()
        });

        let mut cluster = Self {
            disk_limits: DiskLimits::default(),
            disk_reads: Arc::default(),
            data_file_bytes: kv_store.data_file_bytes().unwrap_or(0),
            last_checkpoint: raft_core::clock::now(),
            config,
            persistent,
            volatile,
            leader_state: LeaderState::default(),
            vote_tally: None,
            pre_vote: None,
            log,
            persistence,
            kv_store,
            election_timeout,
            election_deadline,
            known_leader: None,
            peer_outboxes,
            inbox_rx,
            command_rx,
            query_rx,
            admin_rx,
            backup_rx,
            history,
            membership,
            learners: BTreeMap::new(),
            pending_admin: None,
            connector,
            snapshots_taken: 0,
            snapshots_installed: 0,
            elections_started: 0,
            leader_elections_won: 0,
            leadership_lost: 0,
            wal_append: Histogram::default(),
            snapshot_write: Histogram::default(),
            snapshot_sends: HashMap::new(),
            snapshot_cache: None,
            log_given_up: Default::default(),
            outrun: Default::default(),
            outrun_total: HashMap::new(),
            loading_snapshot: false,
            incoming_snapshot: None,
            installing: None,
            taking_snapshot: false,
            backups: backup::Backups::default(),
            trimming_log: false,
            storing_log: false,
            store_retry_at: None,
            trim_retry_at: None,
            jobs: jobs::Jobs::new(jobs::Runner::BlockingThreads),
            snapshot_retry_after: 0,
            dropped_messages: 0,
            pending_commands: HashMap::new(),
            pending_reads: Vec::new(),
            follower_reads: follower_reads::FollowerReads::new(),
            remote_reads: HashMap::new(),
            heartbeat_seq: 0,
            noop_index: 0,
            expiring: None,
            announced: HashMap::new(),
            raising: None,
            snapshot_tx,
            handover: None,
        };

        // The log may name members this process was not told about on startup, and
        // the peers it WAS told about may since have been removed.
        cluster.connect_missing_peers();
        cluster.drop_peers_outside_membership();

        (
            cluster,
            ClusterHandle {
                command_tx,
                query_tx,
                admin_tx,
                backup_tx,
                snapshot_rx,
            },
        )
    }

    /// Heartbeat interval must sit well below the minimum election timeout -
    /// otherwise followers time out and start needless elections even while
    /// a healthy leader is alive. A quarter of the minimum is a conservative margin.
    fn heartbeat_interval(&self) -> Duration {
        self.election_timeout.heartbeat_interval()
    }

    /// For simulations on virtual time, which does not pass while work is done away from the
    /// event loop: how long each piece of it takes, so that things happen meanwhile.
    pub fn simulate_job_time(&mut self, time: std::time::Duration) {
        self.jobs.simulated_time = Some(time);
    }

    pub async fn run(self) {
        self.run_until(std::future::pending()).await
    }

    /// Runs the node until `stop` completes. A leader then hands leadership over to the
    /// follower that holds the most of the log, so the cluster carries on after one round of
    /// votes instead of an election timeout, and returns once that follower leads. Any other
    /// node returns at once.
    pub async fn run_until(mut self, stop: impl std::future::Future<Output = ()>) {
        self.run_steps(stop).await;
        self.answer_queued_requests();
    }

    /// Requests still queued when the node stops were never taken, so nothing of them is in
    /// the log: each is told "not the leader", which a client may safely retry elsewhere,
    /// instead of finding its reply channel closed and having to treat the write as unknown.
    fn answer_queued_requests(&mut self) {
        self.command_rx.close();
        self.query_rx.close();
        self.backup_rx.close();
        let leader_hint = self.known_leader.filter(|&id| id != self.config.id);
        while let Ok(cmd) = self.command_rx.try_recv() {
            let _ = cmd
                .respond_to
                .send(ClientCommandResult::NotLeader { leader_hint });
        }
        self.follower_reads.redirect_all(leader_hint);
        while let Ok(backup) = self.backup_rx.try_recv() {
            let _ = backup
                .respond_to
                .send(BackupReply::NotLeader { leader_hint });
        }
        while let Ok(query) = self.query_rx.try_recv() {
            let _ = query
                .respond_to
                .send(QueryResult::NotLeader { leader_hint });
        }
    }

    async fn run_steps(&mut self, stop: impl std::future::Future<Output = ()>) {
        let mut heartbeat_ticker = tokio::time::interval(self.heartbeat_interval());
        tokio::pin!(stop);
        let mut stopping = false;

        loop {
            let election_sleep = tokio::time::sleep_until(self.election_deadline);
            let handover_deadline = self.handover.as_ref().map(|h| h.deadline);
            let handover_sleep =
                tokio::time::sleep_until(handover_deadline.unwrap_or_else(Instant::now));

            let takes_writes = self.takes_writes();
            tokio::select! {
                () = &mut stop, if !stopping => {
                    stopping = true;
                    if !self.begin_handover() {
                        return;
                    }
                }
                () = handover_sleep, if handover_deadline.is_some() => {
                    warn!("leadership was not handed over in time; stopping anyway");
                    return;
                }
                Some((from, msg)) = self.inbox_rx.recv() => {
                    self.handle_rpc(from, msg);
                }
                Some(cmd) = self.command_rx.recv(), if takes_writes => {
                    let batch = collect_batch(cmd, &mut self.command_rx, self.config.limits.max_batch);
                    self.handle_client_commands(batch);
                }
                Some(query) = self.query_rx.recv() => {
                    let batch = collect_batch(query, &mut self.query_rx, self.config.limits.max_batch);
                    self.handle_client_queries(batch);
                }
                Some(admin) = self.admin_rx.recv() => {
                    self.handle_client_admin(admin);
                }
                Some(backup) = self.backup_rx.recv() => {
                    self.handle_client_backup(backup);
                }
                result = self.jobs.done() => {
                    self.handle_job_result(result);
                }
                _ = heartbeat_ticker.tick(), if self.volatile.role == Role::Leader => {
                    self.heartbeat_tick();
                }
                _ = election_sleep, if self.volatile.role != Role::Leader => {
                    self.begin_pre_vote();
                }
            }

            self.apply_committed_entries();
            self.continue_expiring();
            self.maybe_snapshot();
            self.drive_admin();
            self.drive_reads();
            self.drive_backup();
            self.publish_snapshot();
            if self.drive_handover() {
                return;
            }
        }
    }
}
