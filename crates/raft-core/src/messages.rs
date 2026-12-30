use crate::log::LogEntry;
use crate::state::{NodeId, Term};
use serde::{Deserialize, Serialize};

/// Sent by a Candidate to every other node when starting an election.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteRequest {
    pub term: Term,
    pub candidate_id: NodeId,
    /// Used by the recipient's "at least as up-to-date" check (Raft paper §5.4.1):
    /// a candidate only gets a vote if its log is at least as current as the voter's,
    /// preventing a node with stale log entries from becoming leader.
    pub last_log_index: u64,
    pub last_log_term: Term,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteResponse {
    pub term: Term,
    pub vote_granted: bool,
}

/// Sent by a node whose election timer fired, BEFORE it changes anything, to ask
/// "would you vote for me if I started an election?". Nothing about the sender's
/// or receiver's term or vote changes as a result (Raft dissertation §9.6), so a
/// node that is cut off from the cluster can ask forever without inflating its
/// term and then deposing a healthy leader when it reconnects.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreVoteRequest {
    /// The term the sender WOULD use (its current term + 1). It is not adopted
    /// by anyone who receives it.
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: u64,
    pub last_log_term: Term,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreVoteResponse {
    /// The responder's own current term. A higher one than the asker's tells the
    /// asker it is out of date.
    pub term: Term,
    pub vote_granted: bool,
    /// Echo of `PreVoteRequest::term`, so the asker can tell an answer to the
    /// current round from a late answer to an earlier one.
    pub request_term: Term,
}

/// Sent by the Leader to replicate log entries and as a heartbeat (empty `entries`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesRequest {
    pub term: Term,
    pub leader_id: NodeId,
    /// Index/term of the log entry immediately preceding `entries`, used for the
    /// log-matching consistency check on the follower side.
    pub prev_log_index: u64,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    /// Leader's commit_index, so followers know they can safely apply entries
    /// up to this point to their own state machine.
    pub leader_commit: u64,
    /// Which heartbeat round of this leader's term this request belongs to. The
    /// leader numbers every broadcast it sends and the follower echoes the number
    /// back, so the leader can tell exactly which round an answer refers to. That
    /// is what lets it prove, for a read, that a majority recognised it as leader
    /// AFTER the read arrived (ReadIndex, Raft dissertation §6.4).
    pub seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    pub term: Term,
    pub success: bool,
    /// On rejection, the follower's own last log index - lets the leader jump
    /// `next_index` back efficiently instead of decrementing one at a time.
    pub conflict_index: Option<u64>,
    /// On success: the highest log index the follower has just verified matches
    /// the leader's log (`prev_log_index + entries.len()` of the request being
    /// answered). Echoing it makes every response self-describing, so the leader
    /// never has to guess what a response refers to by looking at its own
    /// (possibly newer) log tail. Always 0 on rejection.
    pub match_index: u64,
    /// Echo of `AppendEntriesRequest::seq`: the heartbeat round this answers.
    pub seq: u64,
}

/// One chunk of a snapshot, sent by a leader to a follower that has fallen behind the
/// part of the log the leader still holds (Raft paper §7). The snapshot travels as the
/// bytes of the snapshot file, which already carry their own format version and
/// checksum, split into chunks so no single message is large.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallSnapshotRequest {
    pub term: Term,
    pub leader_id: NodeId,
    /// The last log entry the snapshot covers. Identifies the transfer: a chunk
    /// that belongs to a different snapshot than the one being received restarts it.
    pub last_included_index: u64,
    pub last_included_term: Term,
    /// Where `data` starts within the snapshot.
    pub offset: u64,
    /// Size of the whole snapshot in bytes.
    pub total_len: u64,
    pub data: Vec<u8>,
    /// True on the final chunk.
    pub done: bool,
    /// The heartbeat round this belongs to, echoed back like `AppendEntriesRequest::seq`.
    pub seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallSnapshotResponse {
    pub term: Term,
    /// The next byte the follower expects. The leader continues from here, so a lost
    /// or repeated chunk, or a follower that restarted mid-transfer, just means the
    /// transfer resumes from where the follower really is.
    pub next_offset: u64,
    /// True once the follower's state includes everything through
    /// `last_included_index`: it was installed by this transfer, or it already had it.
    pub installed: bool,
    /// Echo of the request's `last_included_index`: which transfer this answers.
    pub last_included_index: u64,
    pub seq: u64,
}

/// Sent by a leader that is handing leadership over (Raft dissertation §3.10) to the follower
/// it chose, once that follower holds the whole log: "start an election now". The follower
/// campaigns at once, without a pre-vote and without waiting for its timer, so the cluster
/// changes leader in one round of votes instead of after an election timeout.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutNowRequest {
    pub term: Term,
    pub leader_id: NodeId,
}

/// Sent by a follower that has reads to answer (Raft dissertation §6.4): "what is your commit
/// index?". `id` is echoed, so that the answer to one question is not taken for another's.
///
/// Carries no term: a leader answers only once a majority has confirmed it after the question
/// arrived, and the index is then right whatever term the follower is in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexRequest {
    pub id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexResponse {
    pub id: u64,
    /// Everything committed before the question arrived is at or below this index. `None` if
    /// the node asked does not lead, or stopped leading before it could prove that it did.
    pub read_index: Option<u64>,
}

/// Top-level envelope for everything sent over the wire between nodes.
/// The `transport` crate frames and deserializes into this; raft-core only
/// ever sees `RpcMessage` variants, never raw bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcMessage {
    /// Sent as the first frame on any new connection so the accepting side
    /// knows who just dialed in - raw TCP carries no identity on its own.
    ///
    /// The only message that may still get new fields, at its end: older builds ignore what
    /// comes after the fields they know, and fields that an older build did not send are 0.
    Hello {
        node_id: NodeId,
        /// The newest cluster version this node's build supports. (See the storage crate; to
        /// Raft it is just a number. Builds up to Phase 60 do not send it.)
        supports: u32,
        /// The highest one it agrees to: lower if its operator wants to be able to go back.
        allows: u32,
    },
    RequestVote(RequestVoteRequest),
    RequestVoteResponse(RequestVoteResponse),
    AppendEntries(AppendEntriesRequest),
    AppendEntriesResponse(AppendEntriesResponse),
    PreVote(PreVoteRequest),
    PreVoteResponse(PreVoteResponse),
    // New variants are only ever added at the END: the position of a variant is part
    // of the wire encoding. An older build cannot read a new one and closes the connection, so a
    // new one is only sent while the cluster version says that every member knows it.
    InstallSnapshot(InstallSnapshotRequest),
    InstallSnapshotResponse(InstallSnapshotResponse),
    TimeoutNow(TimeoutNowRequest),
    /// These two are only sent by nodes with `QUORUM_FOLLOWER_READS` on.
    ReadIndex(ReadIndexRequest),
    ReadIndexResponse(ReadIndexResponse),
}

impl RpcMessage {
    /// The node a message says it comes from, for the messages that name their sender: a
    /// candidate asking for a vote, a leader sending entries or a snapshot, and `Hello`.
    ///
    /// The receiver acts on that name (it records a vote for the candidate, and remembers the
    /// leader to redirect clients to), so it must be the node the message actually came from.
    pub fn claimed_sender(&self) -> Option<NodeId> {
        match self {
            RpcMessage::Hello { node_id, .. } => Some(*node_id),
            RpcMessage::RequestVote(req) => Some(req.candidate_id),
            RpcMessage::PreVote(req) => Some(req.candidate_id),
            RpcMessage::AppendEntries(req) => Some(req.leader_id),
            RpcMessage::InstallSnapshot(req) => Some(req.leader_id),
            RpcMessage::TimeoutNow(req) => Some(req.leader_id),
            RpcMessage::RequestVoteResponse(_)
            | RpcMessage::AppendEntriesResponse(_)
            | RpcMessage::PreVoteResponse(_)
            | RpcMessage::ReadIndex(_)
            | RpcMessage::ReadIndexResponse(_)
            | RpcMessage::InstallSnapshotResponse(_) => None,
        }
    }
}
