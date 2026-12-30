//! Unit tests for the cluster task, driving `Cluster` directly: no network, no timers
//! running, real WAL directories. Shared helpers live here; the tests are split by topic.

use super::*;
use crate::config::Limits;
use raft_core::{
    AppendEntriesRequest, AppendEntriesResponse, LogEntry, PreVoteResponse, RequestVoteRequest,
    RequestVoteResponse,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use storage::{DataMode, Wal, WAL_FILE};

mod backup;
mod basics;
mod batching;
mod disk;
mod elections;
mod expiry;
mod flow;
mod follower_reads;
mod handover;
mod install_snapshot;
mod log_trimming;
mod membership;
mod reads;
mod snapshots;
mod versions;

thread_local! {
    /// Where the nodes this test starts from now on keep their data.
    static DATA_MODE: std::cell::Cell<DataMode> = const { std::cell::Cell::new(DataMode::Memory) };
}

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A scratch storage directory, removed on drop. Declare it BEFORE the
/// cluster that uses it so the cluster (and its open files) is dropped first.
struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let n = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        Self(std::env::temp_dir().join(format!("quorum-unit-{nanos}-{n}")))
    }
    fn path(&self) -> &Path {
        &self.0
    }
    fn wal_path(&self) -> PathBuf {
        self.0.join(WAL_FILE)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type Outputs = HashMap<NodeId, mpsc::Receiver<RpcMessage>>;

/// Builds node 1 over `dir` with the given peers, recovering whatever is
/// already stored there (so calling it twice on one directory is a restart).
/// Returns the receivers for each peer's outbound channel so a test can read
/// exactly what this node replied.
fn make_cluster_in(dir: &Path, peer_ids: &[NodeId]) -> (Cluster, Outputs) {
    make_cluster_with_mode(dir, peer_ids, ReadMode::Linearizable)
}

fn make_cluster_with_mode(
    dir: &Path,
    peer_ids: &[NodeId],
    read_mode: ReadMode,
) -> (Cluster, Outputs) {
    make_cluster_full(dir, peer_ids, read_mode, Limits::default())
}

fn make_cluster_with_limits(dir: &Path, peer_ids: &[NodeId], limits: Limits) -> (Cluster, Outputs) {
    make_cluster_full(dir, peer_ids, ReadMode::Linearizable, limits)
}

fn make_cluster_full(
    dir: &Path,
    peer_ids: &[NodeId],
    read_mode: ReadMode,
    limits: Limits,
) -> (Cluster, Outputs) {
    let (cluster, outputs) =
        make_cluster_core(dir, peer_ids, read_mode, limits, discarding_connector());
    (cluster, outputs)
}

/// Unit tests make things time out by hand (`age_all_acks`), so the real clock must not do it
/// for them: with the 150-300 ms default, a slow disk made test leaders step down. A minute of
/// silence must still count as more than five of these timeouts.
fn patient() -> ElectionTimeoutConfig {
    ElectionTimeoutConfig::from_min(Duration::from_secs(5))
}

fn make_cluster_core(
    dir: &Path,
    peer_ids: &[NodeId],
    read_mode: ReadMode,
    limits: Limits,
    connector: PeerConnector,
) -> (Cluster, Outputs) {
    make_cluster_timed(dir, peer_ids, read_mode, limits, connector, patient())
}

fn make_cluster_timed(
    dir: &Path,
    peer_ids: &[NodeId],
    read_mode: ReadMode,
    limits: Limits,
    connector: PeerConnector,
    election_timeout: ElectionTimeoutConfig,
) -> (Cluster, Outputs) {
    let (cluster, _handle, outputs) = make_cluster_with_handle(
        dir,
        peer_ids,
        read_mode,
        limits,
        connector,
        election_timeout,
    );
    (cluster, outputs)
}

/// Like `make_cluster_timed`, keeping the handle clients reach the node through.
fn make_cluster_with_handle(
    dir: &Path,
    peer_ids: &[NodeId],
    read_mode: ReadMode,
    limits: Limits,
    connector: PeerConnector,
    election_timeout: ElectionTimeoutConfig,
) -> (Cluster, ClusterHandle, Outputs) {
    let peers = peer_ids.iter().map(|&id| (id, String::new())).collect();
    let data = DATA_MODE.get();
    let config = NodeConfig {
        id: 1,
        listen_addr: "127.0.0.1:0".to_string(),
        metrics_addr: "127.0.0.1:0".to_string(),
        peers,
        storage_dir: dir.to_path_buf(),
        read_mode,
        limits,
        join: false,
        catch_up_timeout: crate::config::DEFAULT_CATCH_UP_TIMEOUT,
        election_timeout,
        snapshot_threshold: 0,
        snapshot_chunk_bytes: crate::config::DEFAULT_SNAPSHOT_CHUNK_BYTES as usize,
        snapshot_retain: 0,
        data,
        max_cluster_version: storage::CLUSTER_VERSION,
    };
    let mut outboxes = HashMap::new();
    let mut outputs = HashMap::new();
    for &id in peer_ids {
        let (tx, rx) = mpsc::channel(limits.channel_capacity);
        outboxes.insert(id, tx);
        outputs.insert(id, rx);
    }
    let (_inbox_tx, inbox_rx) = mpsc::channel(limits.channel_capacity);
    let recovered = Persistence::open_with(dir, data).expect("storage should open");
    let (mut cluster, handle) = Cluster::new(config, recovered, outboxes, inbox_rx, connector);
    cluster.jobs = jobs::Jobs::new(jobs::Runner::ByHand);
    (cluster, handle, outputs)
}

/// Runs the oldest snapshot job that is waiting and gives the cluster its result. Returns
/// whether there was one.
fn run_job(cluster: &mut Cluster) -> bool {
    let Some(result) = cluster.jobs.run_next() else {
        return false;
    };
    cluster.handle_job_result(result);
    true
}

/// Runs snapshot jobs until none is left.
fn run_jobs(cluster: &mut Cluster) {
    while run_job(cluster) {}
}

/// A connector whose connections lead nowhere: whatever the node sends through
/// them is dropped. For tests that never look at traffic to a new member.
fn discarding_connector() -> PeerConnector {
    Box::new(|_, _| mpsc::channel(1024).0)
}

/// For tests that never look at what the node sends: the peers' receivers
/// are dropped, so sends are silently discarded.
fn build_cluster(dir: &TestDir, peer_ids: &[NodeId]) -> Cluster {
    make_cluster_in(dir.path(), peer_ids).0
}

/// An entry that sets the key `command`, so that entries with different names differ.
fn entry(term: Term, index: u64, command: &str) -> LogEntry {
    LogEntry {
        term,
        index,
        command: Command::Put {
            key: command.to_string(),
            value: Vec::new(),
        }
        .encode()
        .unwrap(),
    }
}

fn append_request(
    term: Term,
    leader_id: NodeId,
    prev_log_index: u64,
    prev_log_term: Term,
    entries: Vec<LogEntry>,
) -> RpcMessage {
    RpcMessage::AppendEntries(AppendEntriesRequest {
        term,
        leader_id,
        prev_log_index,
        prev_log_term,
        entries,
        leader_commit: 0,
        seq: 0,
    })
}

/// Like `append_request`, but the leader also reports how far it has committed.
fn append_request_committing(
    term: Term,
    leader_id: NodeId,
    prev_log_index: u64,
    prev_log_term: Term,
    entries: Vec<LogEntry>,
    leader_commit: u64,
) -> RpcMessage {
    match append_request(term, leader_id, prev_log_index, prev_log_term, entries) {
        RpcMessage::AppendEntries(req) => RpcMessage::AppendEntries(AppendEntriesRequest {
            leader_commit,
            ..req
        }),
        _ => unreachable!(),
    }
}

fn vote_request(term: Term, candidate_id: NodeId) -> RpcMessage {
    RpcMessage::RequestVote(RequestVoteRequest {
        term,
        candidate_id,
        last_log_index: 0,
        last_log_term: 0,
    })
}

fn put_command(key: &str, value: &str) -> ClientCommand {
    put_command_with_receiver(key, value).0
}

/// Like `put_command`, but keeps the receiving end so a test can see what
/// the client would have been told.
fn put_command_with_receiver(
    key: &str,
    value: &str,
) -> (ClientCommand, oneshot::Receiver<ClientCommandResult>) {
    let (respond_to, receiver) = oneshot::channel();
    let command = ClientCommand {
        command: Command::Put {
            key: key.into(),
            value: value.as_bytes().to_vec(),
        },
        respond_to,
    };
    (command, receiver)
}

/// An AppendEntries answer for heartbeat round `seq`. A rejection still proves
/// the follower accepted this leader's term.
fn append_ack(term: Term, seq: u64, success: bool, match_index: u64) -> RpcMessage {
    RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
        term,
        success,
        conflict_index: if success { None } else { Some(0) },
        match_index,
        seq,
    })
}

fn read_query(key: &str) -> (ClientQuery, oneshot::Receiver<QueryResult>) {
    let (respond_to, receiver) = oneshot::channel();
    (
        ClientQuery {
            read: Read::Key(key.into()),
            respond_to,
        },
        receiver,
    )
}

/// A 3-node cluster whose node 1 is leader in term 1 and has committed and
/// applied its own no-op (index 1), so reads are not held up by it.
fn settled_leader(dir: &TestDir) -> Cluster {
    let mut cluster = build_cluster(dir, &[2, 3]);
    cluster.persistent.current_term = 1;
    cluster.become_leader(); // heartbeat round 1, no-op at index 1
    cluster.handle_rpc(2, append_ack(1, 1, true, 1)); // node 2 stores the no-op: committed
    cluster.apply_committed_entries();
    assert_eq!(cluster.volatile.last_applied, 1);
    cluster
}

fn higher_term_response(term: Term) -> RpcMessage {
    RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
        term,
        success: false,
        conflict_index: None,
        match_index: 0,
        seq: 0,
    })
}

fn pre_vote_request(term: Term, candidate_id: NodeId) -> RpcMessage {
    RpcMessage::PreVote(PreVoteRequest {
        term,
        candidate_id,
        last_log_index: 0,
        last_log_term: 0,
    })
}

fn pre_vote_response(term: Term, vote_granted: bool, request_term: Term) -> RpcMessage {
    RpcMessage::PreVoteResponse(PreVoteResponse {
        term,
        vote_granted,
        request_term,
    })
}

/// Makes the node behave as if it last heard from a leader long ago.
fn forget_leader_contact(cluster: &mut Cluster) {
    let long_ago = std::time::Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(std::time::Instant::now);
    cluster.volatile.last_heartbeat = long_ago;
}

/// Makes every follower's last acknowledgement of this leader ancient.
fn age_all_acks(cluster: &mut Cluster) {
    let long_ago = std::time::Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(std::time::Instant::now);
    for acked_at in cluster.leader_state.last_ack.values_mut() {
        *acked_at = long_ago;
    }
}

/// Every message this node has queued for `peer`, oldest first.
fn drain(outputs: &mut Outputs, peer: NodeId) -> Vec<RpcMessage> {
    let rx = outputs.get_mut(&peer).unwrap();
    let mut messages = Vec::new();
    while let Ok(msg) = rx.try_recv() {
        messages.push(msg);
    }
    messages
}

/// The vote reply this node sent to `peer`, if any.
fn vote_reply(outputs: &mut Outputs, peer: NodeId) -> RequestVoteResponse {
    match outputs.get_mut(&peer).unwrap().try_recv() {
        Ok(RpcMessage::RequestVoteResponse(resp)) => resp,
        other => panic!("expected a vote reply to node {peer}, got {other:?}"),
    }
}
