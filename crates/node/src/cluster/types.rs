//! The public types other parts of the node use to talk to the cluster task: client requests
//! and their results, membership changes, and the published state.

use super::*;

/// A write command submitted by a client. `respond_to` is resolved once the
/// command's log entry is actually committed and applied - not when it's
/// merely appended.
pub struct ClientCommand {
    pub command: Command,
    pub respond_to: oneshot::Sender<ClientCommandResult>,
}

#[derive(Debug, Clone)]
pub enum ClientCommandResult {
    Applied(Option<Vec<u8>>),
    /// A client session was opened; this is its id.
    SessionOpened(u64),
    /// A retried copy of a session write that was already applied. Nothing changed this
    /// time; the write is in effect.
    Duplicate,
    /// A transaction whose check at this position (from 0) did not hold. Nothing changed.
    Conflict {
        failed_check: u32,
    },
    /// The write names a client session this cluster does not have (never opened, or
    /// closed for being idle or to make room). Nothing changed.
    SessionUnknown,
    /// The session holds as many unacknowledged writes as it may. Nothing changed.
    SessionFull,
    NotLeader {
        leader_hint: Option<NodeId>,
    },
    /// This node was the leader when it accepted the write but lost leadership
    /// before the write was confirmed. The outcome is UNKNOWN, not "failed": the
    /// entry may already be on a majority, in which case the next leader will
    /// commit it, or it may be discarded. Callers must not assume either.
    LeadershipLost,
    /// The leader already holds as many unfinished writes as it will carry, so
    /// this one was NOT accepted: nothing was logged or replicated. Retrying is
    /// safe, unlike `LeadershipLost`.
    Overloaded,
}

/// A read request. Deliberately NOT a `Command` / NOT routed through the
/// replicated log - a read doesn't change state, so there's nothing to
/// replicate.
///
/// By default reads are linearizable (ReadIndex, Raft dissertation §6.4): the
/// leader records its commit index, proves with a heartbeat round that a majority
/// still recognises it as leader, waits until its state machine has applied up to
/// the recorded index, and only then answers from its local state. A leader that
/// has been cut off therefore cannot return a stale value; it answers "not the
/// leader" instead. `ReadMode::Local` skips the proof for speed.
pub struct ClientQuery {
    pub read: Read,
    pub respond_to: oneshot::Sender<QueryResult>,
}

/// What a read asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Read {
    /// The value of one key.
    Key(String),
    /// A page of the keys that start with a prefix.
    Keys(storage::Listing),
}

#[derive(Debug, Clone)]
pub enum QueryResult {
    Value(Option<Vec<u8>>),
    /// The same answer, just as current, from a node that is not the leader.
    FollowerValue(Option<Vec<u8>>),
    /// The page of keys that was asked for. `from_follower`: from a node that is not the leader,
    /// and just as current.
    Page {
        page: storage::Page,
        from_follower: bool,
    },
    NotLeader {
        leader_hint: Option<NodeId>,
    },
    /// The leader already holds as many waiting reads as it will carry. Retry.
    Overloaded,
}

/// How a node opens a connection to a peer it has just learned about (a node
/// being added to the cluster). Given the peer's id and address it returns the
/// queue that messages for that peer are written to; the connection behind it is
/// the connector's business, and may be a real TCP link or, in tests, a channel
/// into a simulated network. The cluster itself never touches a socket.
pub type PeerConnector = Box<dyn Fn(NodeId, &str) -> mpsc::Sender<RpcMessage> + Send + 'static>;

/// A change to the cluster's membership, one server at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipChange {
    /// Add `id`, reachable at `addr`, as a voting member. The node first joins as
    /// a non-voting learner and is only promoted once it has caught up.
    Add { id: NodeId, addr: String },
    /// Remove `id` from the voting members.
    Remove { id: NodeId },
}

pub struct ClientAdmin {
    pub change: MembershipChange,
    /// Resolved once the change is COMMITTED, not merely accepted.
    pub respond_to: oneshot::Sender<AdminResult>,
}

#[derive(Debug, Clone)]
pub enum AdminResult {
    /// The change was committed and is in effect cluster-wide.
    Applied {
        members: Vec<NodeId>,
    },
    NotLeader {
        leader_hint: Option<NodeId>,
    },
    /// The change was refused and NOTHING was logged, so retrying (once the reason
    /// has gone) is always safe.
    Rejected(AdminRejection),
    /// This node lost leadership while the change was in progress. The outcome is
    /// UNKNOWN: the entry may already be on a majority and be committed by the next
    /// leader. Check the membership before retrying.
    LeadershipLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminRejection {
    /// This leader has not yet committed an entry of its own term, so it cannot be
    /// sure what the current configuration is. Retry in a moment.
    NotReady,
    /// Another membership change has not finished. Only one may be in flight, which
    /// is exactly what makes single-server changes safe.
    ChangeInProgress,
    AlreadyMember,
    NotMember,
    /// The cluster must keep at least one voting member.
    LastMember,
    /// A node to add needs an address the others can dial.
    BadAddress,
    /// The joining node did not catch up with the log in time, or the caller gave
    /// up waiting. It was not added.
    CatchUpFailed,
    /// The joining node runs an older build, which does not support the cluster version.
    TooOld,
}

impl std::fmt::Display for AdminRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            AdminRejection::NotReady => {
                "this leader has not committed an entry of its own term yet; retry shortly"
            }
            AdminRejection::ChangeInProgress => {
                "another membership change is still in progress; only one at a time is allowed"
            }
            AdminRejection::AlreadyMember => "that node is already a member of the cluster",
            AdminRejection::NotMember => "that node is not a member of the cluster",
            AdminRejection::LastMember => "the last remaining member cannot be removed",
            AdminRejection::BadAddress => "a node to add needs a non-empty address (host:port)",
            AdminRejection::CatchUpFailed => {
                "the new node did not catch up with the log in time and was not added"
            }
            AdminRejection::TooOld => {
                "the new node runs an older version of Quorum, which this cluster has left behind"
            }
        })
    }
}

/// Read-only view of cluster state, published after every event-loop
/// iteration for the dashboard to stream over WebSocket.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ClusterSnapshot {
    pub node_id: NodeId,
    pub role: String,
    pub current_term: Term,
    pub commit_index: u64,
    pub last_applied: u64,
    pub log_len: u64,
    pub leader_hint: Option<NodeId>,
    /// Times the log has been forced to disk. With group commit this grows much
    /// more slowly than the number of writes under load.
    pub wal_syncs: u64,
    /// Outbound peer messages discarded because that peer's queue was full.
    pub dropped_messages: u64,
    /// The voting members this node currently believes in, in id order. A change
    /// shows here as soon as the entry reaches this node's log, before it commits.
    pub members: Vec<NodeId>,
    /// Nodes the leader is bringing up to date before admitting them as voters.
    /// Only ever non-empty on a leader with an add in progress.
    pub learners: Vec<NodeId>,
    /// Index the newest snapshot on disk reaches (0 if none has been taken).
    pub snapshot_index: u64,
    /// Index of the last log entry that has been discarded; the log starts after it.
    pub log_base: u64,
    /// Snapshots this process has taken since it started.
    pub snapshots_taken: u64,
    /// Snapshots this process has received from a leader and installed.
    pub snapshots_installed: u64,
    /// Elections this node has started since it started.
    pub elections_started: u64,
    /// Times this node has become leader.
    pub leader_elections_won: u64,
    /// Times this node has stopped being leader.
    pub leadership_lost: u64,
    /// How long writing entries to the log (including the flush) has taken.
    pub wal_append: Histogram,
    /// How long writing snapshots has taken.
    pub snapshot_write: Histogram,
    /// Replication progress of every other node, as seen by a leader (empty otherwise).
    pub peers: Vec<PeerSnapshot>,
    /// Client sessions open in this node's state machine.
    pub client_sessions: u64,
    /// Client sessions this node's state machine closed for being idle since it started.
    pub client_sessions_expired: u64,
    /// Keys in this node's state machine (with the data on the disk: at the last checkpoint).
    pub keys: u64,
    /// How many of them expire some day.
    pub keys_expiring: u64,
    /// Keys this node's state machine removed for having expired, since it started.
    pub keys_expired: u64,
    /// Reads this node has answered while it was not the leader, since it started.
    pub follower_reads: u64,
    /// Whether the keys and values are on the disk.
    pub data_on_disk: bool,
    /// The size of the data file at the last checkpoint (0 if the data is in memory).
    pub data_file_bytes: u64,
    /// What was written since the last checkpoint and is only in memory and in the log.
    pub unsaved_bytes: u64,
    /// The release this node runs.
    pub release: &'static str,
    /// The cluster version: what the nodes may write for each other. Raised once every member
    /// supports the next one.
    pub cluster_version: u32,
    /// The newest one this node's build supports.
    pub supported_cluster_version: u32,
}

/// How far one other node has got, from the leader's point of view.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct PeerSnapshot {
    pub id: NodeId,
    /// Highest log index known to be on that node.
    pub match_index: u64,
    /// The next entry the leader will send it.
    pub next_index: u64,
    /// How long ago it last answered; `None` if it never has since this leader took over.
    pub millis_since_ack: Option<u64>,
    /// True while the leader is sending it a snapshot.
    pub snapshot_transfer: bool,
    /// True if it has stopped answering and held back so much log that the leader no longer
    /// keeps the log for it: it will be sent a snapshot when it comes back.
    pub log_given_up: bool,
    /// How often it fell so far behind, while answering, that it was sent a snapshot instead of
    /// the log, since the leader's process started.
    pub outrun_total: u64,
    /// True if it is being brought up to date and is not yet a voting member.
    pub learner: bool,
    /// The newest cluster version it said it supports and allows; `None` if it has not said yet.
    pub allows_cluster_version: Option<u32>,
}

pub struct ClusterHandle {
    pub command_tx: mpsc::Sender<ClientCommand>,
    pub query_tx: mpsc::Sender<ClientQuery>,
    pub admin_tx: mpsc::Sender<ClientAdmin>,
    pub backup_tx: mpsc::Sender<ClientBackup>,
    pub snapshot_rx: watch::Receiver<ClusterSnapshot>,
}
