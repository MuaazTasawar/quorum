//! Shared harness for multi-node integration tests.
//!
//! Every node is a real `Cluster` task over a real on-disk `Persistence`
//! directory. Only the network is simulated: in-process channels stand in for
//! TCP (the transport crate has its own tests for framing and sockets), which
//! is what makes it possible to cut and restore links, and to crash and restart
//! a node over the same storage directory.
//!
//! Each test binary uses a different subset of this module.
#![allow(dead_code)]

pub mod linearizability;

use node::cluster::{
    AdminResult, ClientAdmin, ClientCommand, ClientCommandResult, ClientQuery, Cluster,
    ClusterHandle, ClusterSnapshot, MembershipChange, PeerConnector, QueryResult, Read,
};
use node::config::{
    Limits, NodeConfig, ReadMode, DEFAULT_CATCH_UP_TIMEOUT, DEFAULT_SNAPSHOT_CHUNK_BYTES,
};
use node::metrics_api::{router, AppState};
use raft_core::{NodeId, RpcMessage};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use storage::{Command, DataMode, DiskOptions, Persistence};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

type Inbox = mpsc::Sender<(NodeId, RpcMessage)>;

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// The election timeout of clusters that run on the real clock: the node binary's own
/// default (1-2 s). Every node of a test cluster shares the test's one runtime thread,
/// and every fsync blocks that thread, so a busy disk can hold back heartbeats for
/// hundreds of milliseconds; with the textbook 150-300 ms, followers then started
/// elections in the middle of tests that need one stable leader.
pub fn real_time_elections() -> raft_core::ElectionTimeoutConfig {
    raft_core::ElectionTimeoutConfig::from_min(node::config::DEFAULT_ELECTION_TIMEOUT)
}

/// How long to wait for a leader to be elected, at start or after a failure: several
/// election timeouts, with room for a slow machine. Only a failing test waits this long.
pub const ELECTION_WAIT: Duration = Duration::from_secs(15);

/// The longest a follower waits before campaigning. A test that checks nothing happens
/// (no churn, no disruption) has to wait at least this long, or it proves nothing.
pub fn longest_election_timeout() -> Duration {
    real_time_elections().max
}

/// Long enough for a node to time out, and campaign, several times over.
pub fn several_election_timeouts() -> Duration {
    longest_election_timeout() * 3
}

/// The simulated network: which links are cut, and where each node's inbox is.
/// Inboxes are looked up at delivery time so a restarted node, which gets a
/// brand-new inbox, receives messages sent by links created before it restarted.
#[derive(Default)]
pub struct Network {
    blocked: Mutex<HashSet<(NodeId, NodeId)>>,
    /// Nodes that data reaches slowly, and how many bytes a second get through to them.
    slow: Mutex<HashMap<NodeId, u64>>,
    inboxes: Mutex<HashMap<NodeId, Inbox>>,
    /// What each node says when it connects to another.
    hellos: Mutex<HashMap<NodeId, RpcMessage>>,
}

impl Network {
    fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked.lock().unwrap().contains(&(from, to))
    }

    /// How long a message takes to get through to `to`.
    fn time_to_send(&self, to: NodeId, msg: &RpcMessage) -> Option<Duration> {
        let bytes_per_second = *self.slow.lock().unwrap().get(&to)?;
        let bytes: usize = match msg {
            RpcMessage::AppendEntries(r) => r.entries.iter().map(|e| e.command.len()).sum(),
            RpcMessage::InstallSnapshot(r) => r.data.len(),
            _ => 0,
        };
        (bytes > 0).then(|| Duration::from_secs_f64(bytes as f64 / bytes_per_second as f64))
    }

    fn inbox(&self, to: NodeId) -> Option<Inbox> {
        self.inboxes.lock().unwrap().get(&to).cloned()
    }

    fn register(&self, id: NodeId, inbox: Inbox) {
        self.inboxes.lock().unwrap().insert(id, inbox);
    }

    fn unregister(&self, id: NodeId) {
        self.inboxes.lock().unwrap().remove(&id);
    }
}

/// One direction of one link. Messages to a blocked or dead destination are
/// silently dropped, which is what a real partition or crash looks like.
fn spawn_link(
    network: Arc<Network>,
    from: NodeId,
    to: NodeId,
    capacity: usize,
) -> mpsc::Sender<RpcMessage> {
    let (tx, mut rx) = mpsc::channel::<RpcMessage>(capacity);
    tokio::spawn(async move {
        let mut connected_to: Option<Inbox> = None;
        while let Some(msg) = rx.recv().await {
            if network.is_blocked(from, to) {
                continue;
            }
            if let Some(time) = network.time_to_send(to, &msg) {
                tokio::time::sleep(time).await;
            }
            if let Some(inbox) = network.inbox(to) {
                // A node that was started again has to be connected to again.
                if !connected_to.is_some_and(|before| before.same_channel(&inbox)) {
                    let hello = network.hellos.lock().unwrap().get(&from).cloned();
                    if let Some(hello) = hello {
                        let _ = inbox.send((from, hello)).await;
                    }
                }
                connected_to = Some(inbox.clone());
                // Like a real socket, waiting for room pushes back on the sender.
                let _ = inbox.send((from, msg)).await;
            }
        }
    });
    tx
}

/// With `QUORUM_TEST_DATA=disk`, every node of every test keeps its data on the disk.
fn data_on_disk_everywhere() -> bool {
    std::env::var("QUORUM_TEST_DATA").is_ok_and(|mode| mode == "disk")
}

/// Opens a node's storage. A node that a test crashes shares its process with the others: a thread
/// that was writing a checkpoint for it goes on, and has the data file open, until that is done.
/// With a real process that ends too.
fn open_storage(dir: &std::path::Path, data: DataMode) -> storage::Recovered {
    let mut waited = Duration::ZERO;
    loop {
        match Persistence::open_with(dir, data) {
            Ok(recovered) => return recovered,
            Err(e) if e.to_string().contains("already open") && waited.as_secs() < 20 => {
                std::thread::sleep(Duration::from_millis(10));
                waited += Duration::from_millis(10);
            }
            Err(e) => panic!("storage should open: {e}"),
        }
    }
}

struct TestNode {
    handle: ClusterHandle,
    join: JoinHandle<()>,
    /// Asks the node to stop the way a signal does: a leader hands leadership over first.
    stop: oneshot::Sender<()>,
}

pub struct TestCluster {
    /// Every node ever started, members or not: the simulated network links them
    /// all, and a removed node keeps running until a test stops it.
    ids: Vec<NodeId>,
    /// Nodes started with `QUORUM_JOIN`: they wait to be admitted instead of voting.
    joiners: HashSet<NodeId>,
    /// Nodes that keep their keys and values on the disk.
    on_disk: HashSet<NodeId>,
    /// Nodes that do not agree to a higher cluster version than this.
    max_cluster_version: HashMap<NodeId, u32>,
    catch_up_timeout: Duration,
    /// Snapshot after this many applied entries (0 = never) and keep this many
    /// entries behind it. Applies to nodes launched afterwards.
    snapshot_threshold: u64,
    snapshot_retain: u64,
    /// See `Cluster::simulate_job_time`.
    job_time: Option<Duration>,
    /// Size of each piece a snapshot is sent in.
    snapshot_chunk_bytes: usize,
    network: Arc<Network>,
    nodes: BTreeMap<NodeId, TestNode>,
    base_dir: PathBuf,
    read_mode: ReadMode,
    limits: Limits,
    election_timeout: raft_core::ElectionTimeoutConfig,
}

impl TestCluster {
    /// Starts every node in `ids`, fully meshed, each over its own fresh
    /// storage directory. Must be called from inside a tokio runtime.
    pub fn start(ids: &[NodeId]) -> Self {
        Self::start_with_read_mode(ids, ReadMode::Linearizable)
    }

    /// Like `start`, but with an explicit read mode for every node.
    pub fn start_with_read_mode(ids: &[NodeId], read_mode: ReadMode) -> Self {
        Self::start_full(ids, read_mode, Limits::default())
    }

    /// For simulations on virtual time: the textbook 150-300 ms election timeout. Virtual
    /// time does not advance while a node blocks on its disk, so the spurious elections
    /// that rule it out on the real clock cannot happen, and short timeouts mean many more
    /// elections, and so more chances to catch a bug, per simulated second.
    ///
    /// Every node snapshots after `snapshot_threshold` applied entries (0: never).
    pub fn start_simulated(ids: &[NodeId], read_mode: ReadMode, snapshot_threshold: u64) -> Self {
        Self::build(
            ids,
            read_mode,
            Limits::default(),
            (snapshot_threshold, 0, DEFAULT_SNAPSHOT_CHUNK_BYTES as usize),
            raft_core::ElectionTimeoutConfig::default(),
            Some(Duration::from_millis(40)),
        )
    }

    /// Like `start`, but with explicit queue limits for every node.
    pub fn start_with_limits(ids: &[NodeId], limits: Limits) -> Self {
        Self::start_full(ids, ReadMode::Linearizable, limits)
    }

    /// Like `start`, but every node snapshots after `threshold` applied entries,
    /// keeping `retain` entries behind each snapshot.
    pub fn start_with_snapshots(ids: &[NodeId], threshold: u64, retain: u64) -> Self {
        Self::start_with_snapshot_chunks(
            ids,
            threshold,
            retain,
            DEFAULT_SNAPSHOT_CHUNK_BYTES as usize,
        )
    }

    /// Like `start_with_snapshots`, as if every node still ran a build from before there was a
    /// cluster version, until `set_max_cluster_version` and a restart.
    pub fn start_before_an_upgrade(ids: &[NodeId], threshold: u64) -> Self {
        let mut cluster = Self::start_with_snapshots(&[], threshold, 0);
        cluster.ids = ids.to_vec();
        for &id in ids {
            cluster.set_max_cluster_version(id, 0);
            cluster.launch(id);
        }
        cluster
    }

    /// Like `start_with_snapshot_chunks`, with explicit limits.
    pub fn start_with_snapshot_chunks_and_limits(
        ids: &[NodeId],
        (threshold, retain, chunk_bytes): (u64, u64, usize),
        limits: Limits,
    ) -> Self {
        Self::start_full_with(
            ids,
            ReadMode::Linearizable,
            limits,
            threshold,
            retain,
            chunk_bytes,
        )
    }

    /// Like `start_with_snapshots`, with explicit limits.
    pub fn start_with_snapshots_and_limits(
        ids: &[NodeId],
        threshold: u64,
        retain: u64,
        limits: Limits,
    ) -> Self {
        Self::start_full_with(
            ids,
            ReadMode::Linearizable,
            limits,
            threshold,
            retain,
            DEFAULT_SNAPSHOT_CHUNK_BYTES as usize,
        )
    }

    /// Like `start_with_snapshots`, and snapshots sent between nodes travel in pieces of
    /// `chunk_bytes` (small, to force many pieces).
    pub fn start_with_snapshot_chunks(
        ids: &[NodeId],
        threshold: u64,
        retain: u64,
        chunk_bytes: usize,
    ) -> Self {
        Self::start_full_with(
            ids,
            ReadMode::Linearizable,
            Limits::default(),
            threshold,
            retain,
            chunk_bytes,
        )
    }

    fn start_full(ids: &[NodeId], read_mode: ReadMode, limits: Limits) -> Self {
        Self::start_full_with(
            ids,
            read_mode,
            limits,
            0,
            0,
            DEFAULT_SNAPSHOT_CHUNK_BYTES as usize,
        )
    }

    fn start_full_with(
        ids: &[NodeId],
        read_mode: ReadMode,
        limits: Limits,
        snapshot_threshold: u64,
        snapshot_retain: u64,
        snapshot_chunk_bytes: usize,
    ) -> Self {
        Self::build(
            ids,
            read_mode,
            limits,
            (snapshot_threshold, snapshot_retain, snapshot_chunk_bytes),
            real_time_elections(),
            None,
        )
    }

    fn build(
        ids: &[NodeId],
        read_mode: ReadMode,
        limits: Limits,
        (snapshot_threshold, snapshot_retain, snapshot_chunk_bytes): (u64, u64, usize),
        election_timeout: raft_core::ElectionTimeoutConfig,
        job_time: Option<Duration>,
    ) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let n = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let base_dir = std::env::temp_dir().join(format!("quorum-itest-{nanos}-{n}"));
        std::fs::create_dir_all(&base_dir).expect("test dir should be creatable");

        let mut cluster = Self {
            ids: ids.to_vec(),
            joiners: HashSet::new(),
            // A simulated cluster is a mixed one.
            on_disk: ids
                .iter()
                .copied()
                .filter(|id| job_time.is_some() && id % 2 == 0)
                .collect(),
            // ... and on its way to the newest version.
            max_cluster_version: ids
                .iter()
                .filter(|_| job_time.is_some())
                .take(1)
                .map(|&id| (id, 0))
                .collect(),
            catch_up_timeout: DEFAULT_CATCH_UP_TIMEOUT,
            snapshot_threshold,
            snapshot_retain,
            job_time,
            snapshot_chunk_bytes,
            network: Arc::new(Network::default()),
            nodes: BTreeMap::new(),
            base_dir,
            read_mode,
            limits,
            election_timeout,
        };
        for &id in ids {
            cluster.launch(id);
        }
        cluster
    }

    /// Where node `id` keeps its storage (log, hard state, snapshot).
    pub fn node_dir(&self, id: NodeId) -> PathBuf {
        self.base_dir.join(format!("node{id}"))
    }

    /// Where node `id` keeps its write-ahead log.
    pub fn wal_path(&self, id: NodeId) -> PathBuf {
        self.node_dir(id).join(storage::WAL_FILE)
    }

    /// Brings node `id` up over its storage directory, recovering whatever is
    /// already there. Used for both first start and restart.
    fn launch(&mut self, id: NodeId) {
        let peers: Vec<NodeId> = self.ids.iter().copied().filter(|&p| p != id).collect();
        self.launch_with_peers(id, &peers);
    }

    /// Like `launch`, but the node is told only about `peers`, as if its
    /// `QUORUM_PEERS` were out of date. Whatever its log or snapshot says about the
    /// real membership must win.
    fn launch_with_peers(&mut self, id: NodeId, peers: &[NodeId]) {
        let (inbox_tx, inbox_rx) = mpsc::channel(self.limits.channel_capacity);
        self.network.register(id, inbox_tx);

        let mut peer_outboxes = HashMap::new();
        for &peer in peers {
            if peer != id {
                peer_outboxes.insert(
                    peer,
                    spawn_link(self.network.clone(), id, peer, self.limits.channel_capacity),
                );
            }
        }

        let data = if self.on_disk.contains(&id) || data_on_disk_everywhere() {
            DataMode::Disk(DiskOptions::default())
        } else {
            DataMode::Memory
        };
        let config = NodeConfig {
            id,
            listen_addr: "127.0.0.1:0".to_string(),
            metrics_addr: "127.0.0.1:0".to_string(),
            peers: peer_outboxes
                .keys()
                .map(|&pid| (pid, String::new()))
                .collect(),
            storage_dir: self.node_dir(id),
            read_mode: self.read_mode,
            limits: self.limits,
            join: self.joiners.contains(&id),
            catch_up_timeout: self.catch_up_timeout,
            election_timeout: self.election_timeout,
            snapshot_threshold: self.snapshot_threshold,
            snapshot_chunk_bytes: self.snapshot_chunk_bytes,
            snapshot_retain: self.snapshot_retain,
            data,
            max_cluster_version: self
                .max_cluster_version
                .get(&id)
                .copied()
                .unwrap_or(storage::CLUSTER_VERSION),
        };
        let hello = config.hello();
        self.network.hellos.lock().unwrap().insert(id, hello);

        // How this node dials a member it learns about from the log (a node that
        // was added after it started): a link into the simulated network.
        let connector: PeerConnector = {
            let network = self.network.clone();
            let capacity = self.limits.channel_capacity;
            Box::new(move |peer, _addr| spawn_link(network.clone(), id, peer, capacity))
        };

        let recovered = open_storage(&self.node_dir(id), data);
        let (mut cluster, handle) =
            Cluster::new(config, recovered, peer_outboxes, inbox_rx, connector);
        if let Some(time) = self.job_time {
            cluster.simulate_job_time(time);
        }
        let (stop, stop_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(cluster.run_until(async move {
            let _ = stop_rx.await;
        }));
        self.nodes.insert(id, TestNode { handle, join, stop });
    }

    // ---- membership ---------------------------------------------------------

    /// Makes snapshots sent by nodes launched from now on travel in pieces of this
    /// many bytes (small, to force many chunks).
    pub fn set_snapshot_chunk_bytes(&mut self, bytes: usize) {
        self.snapshot_chunk_bytes = bytes;
    }

    /// Makes nodes launched from now on snapshot every `threshold` applied entries,
    /// keeping `retain` entries behind the snapshot.
    pub fn set_snapshots(&mut self, threshold: u64, retain: u64) {
        self.snapshot_threshold = threshold;
        self.snapshot_retain = retain;
    }

    /// Makes a node keep its keys and values on the disk, or in memory again, from the next time it
    /// is launched.
    pub fn set_on_disk(&mut self, id: NodeId, on_disk: bool) {
        if on_disk {
            self.on_disk.insert(id);
        } else {
            self.on_disk.remove(&id);
        }
    }

    /// The highest cluster version a node agrees to, from the next time it is launched.
    pub fn set_max_cluster_version(&mut self, id: NodeId, version: u32) {
        self.max_cluster_version.insert(id, version);
    }

    /// How long a node being added gets to catch up before the leader abandons it.
    /// Applies to nodes launched (or restarted) afterwards.
    pub fn set_catch_up_timeout(&mut self, timeout: Duration) {
        self.catch_up_timeout = timeout;
    }

    /// Starts a brand-new node that is NOT yet a member: it knows the current
    /// nodes as peers (so it can answer the leader) but waits to be admitted.
    pub fn start_joiner(&mut self, id: NodeId) {
        assert!(!self.ids.contains(&id), "node {id} already exists");
        self.joiners.insert(id);
        self.launch(id);
        self.ids.push(id);
    }

    /// Asks node `id` to make a membership change and waits for the answer.
    pub async fn change_membership(&self, id: NodeId, change: MembershipChange) -> AdminResult {
        let (respond_to, receiver) = oneshot::channel();
        self.nodes[&id]
            .handle
            .admin_tx
            .send(ClientAdmin { change, respond_to })
            .await
            .expect("admin channel should be open");
        receiver.await.expect("cluster should respond")
    }

    pub async fn add_member(&self, via: NodeId, new_id: NodeId) -> AdminResult {
        let change = MembershipChange::Add {
            id: new_id,
            addr: format!("node{new_id}:7000"),
        };
        self.change_membership(via, change).await
    }

    pub async fn remove_member(&self, via: NodeId, id: NodeId) -> AdminResult {
        self.change_membership(via, MembershipChange::Remove { id })
            .await
    }

    /// The voting members node `id` currently believes in.
    pub fn members_of(&self, id: NodeId) -> Vec<NodeId> {
        self.snapshot(id).members
    }

    // ---- failures -----------------------------------------------------------

    /// Hard-kills a node: no shutdown, no goodbye. Waits for the task to be fully
    /// gone so its files are closed before a restart reopens them.
    pub async fn crash(&mut self, id: NodeId) {
        let node = self.nodes.remove(&id).expect("node should be running");
        node.join.abort();
        let _ = node.join.await;
        self.network.unregister(id);
    }

    /// Asks node `id` to stop as a signal would, and waits until it has: a leader first hands
    /// leadership over. The node is then off the network, like a crashed one.
    pub async fn stop(&mut self, id: NodeId) {
        let node = self.nodes.remove(&id).expect("node should be running");
        let _ = node.stop.send(());
        tokio::time::timeout(Duration::from_secs(10), node.join)
            .await
            .expect("a stopping node should be done within its handover timeout")
            .expect("the node task should not panic");
        self.network.unregister(id);
    }

    /// Restarts a crashed node over the same storage directory.
    pub async fn restart(&mut self, id: NodeId) {
        assert!(!self.nodes.contains_key(&id), "node {id} is still running");
        self.launch(id);
    }

    /// Restarts a crashed node telling it only about `peers`.
    pub async fn restart_with_peers(&mut self, id: NodeId, peers: &[NodeId]) {
        assert!(!self.nodes.contains_key(&id), "node {id} is still running");
        self.launch_with_peers(id, peers);
    }

    /// Cuts every link between `id` and every other node, in both directions.
    pub fn isolate(&self, id: NodeId) {
        let mut blocked = self.network.blocked.lock().unwrap();
        for &other in &self.ids {
            if other != id {
                blocked.insert((id, other));
                blocked.insert((other, id));
            }
        }
    }

    /// Cuts every link between the two groups, in both directions.
    pub fn partition(&self, group_a: &[NodeId], group_b: &[NodeId]) {
        let mut blocked = self.network.blocked.lock().unwrap();
        for &a in group_a {
            for &b in group_b {
                blocked.insert((a, b));
                blocked.insert((b, a));
            }
        }
    }

    /// Cuts ONE direction of one link: messages from `from` to `to` are dropped,
    /// while `to` can still reach `from`. Models the awkward real-world failure
    /// where a follower stops hearing its leader but can still talk to everyone.
    pub fn cut_link(&self, from: NodeId, to: NodeId) {
        self.network.blocked.lock().unwrap().insert((from, to));
    }

    /// Lets log entries and snapshots through to `id` at no more than `bytes_per_second`.
    pub fn slow_down(&self, id: NodeId, bytes_per_second: u64) {
        let mut slow = self.network.slow.lock().unwrap();
        slow.insert(id, bytes_per_second);
    }

    /// Restores every cut link.
    pub fn heal(&self) {
        self.network.blocked.lock().unwrap().clear();
    }

    // ---- observation --------------------------------------------------------

    pub fn live_ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    pub fn snapshot(&self, id: NodeId) -> ClusterSnapshot {
        self.nodes[&id].handle.snapshot_rx.borrow().clone()
    }

    pub fn leaders(&self) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter(|(_, node)| node.handle.snapshot_rx.borrow().role == "Leader")
            .map(|(&id, _)| id)
            .collect()
    }

    /// Polls until `condition` holds, or panics with `what` after `timeout`.
    pub async fn wait_until(
        &self,
        timeout: Duration,
        what: &str,
        condition: impl Fn(&TestCluster) -> bool,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if condition(self) {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("timed out after {timeout:?} waiting for: {what}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits until one of `candidates` reports itself Leader and returns it.
    pub async fn wait_for_leader_among(&self, candidates: &[NodeId], timeout: Duration) -> NodeId {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            for &id in candidates {
                if let Some(node) = self.nodes.get(&id) {
                    if node.handle.snapshot_rx.borrow().role == "Leader" {
                        return id;
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("no leader among {candidates:?} within {timeout:?}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn wait_for_leader(&self, timeout: Duration) -> NodeId {
        let live = self.live_ids();
        self.wait_for_leader_among(&live, timeout).await
    }

    /// Waits until every node has raised the cluster version. A new cluster logs that entry by
    /// itself shortly after it elects a leader, so a test that compares log lengths waits first.
    pub async fn wait_for_the_cluster_version(&self, timeout: Duration) {
        self.wait_until(timeout, "every node to raise the cluster version", |c| {
            let mut ids = c.live_ids().into_iter();
            ids.all(|id| c.snapshot(id).cluster_version == storage::CLUSTER_VERSION)
        })
        .await;
    }

    // ---- client operations --------------------------------------------------

    /// Serves node `id`'s real HTTP API (the same router the node binary uses) on
    /// a free local port and returns its address. Lets a test exercise the whole
    /// path: HTTP request -> cluster -> consensus -> HTTP response.
    pub async fn serve_http(&self, id: NodeId, request_timeout: Duration) -> SocketAddr {
        self.serve_http_limited(id, request_timeout, node::config::DEFAULT_MAX_VALUE_BYTES)
            .await
    }

    /// Like `serve_http`, with the largest accepted value set to `max_value_bytes`.
    pub async fn serve_http_limited(
        &self,
        id: NodeId,
        request_timeout: Duration,
        max_value_bytes: usize,
    ) -> SocketAddr {
        self.serve_http_full(id, request_timeout, max_value_bytes, Default::default())
            .await
    }

    /// Like `serve_http`, with API authentication set to `auth`.
    pub async fn serve_http_with_auth(
        &self,
        id: NodeId,
        request_timeout: Duration,
        auth: node::auth::Auth,
    ) -> SocketAddr {
        self.serve_http_full(
            id,
            request_timeout,
            node::config::DEFAULT_MAX_VALUE_BYTES,
            auth,
        )
        .await
    }

    /// Serves HTTP with every knob: the request timeout, the value limit and the API auth.
    pub async fn serve_http_full(
        &self,
        id: NodeId,
        request_timeout: Duration,
        max_value_bytes: usize,
        auth: node::auth::Auth,
    ) -> SocketAddr {
        self.serve_core(id, request_timeout, max_value_bytes, auth, None)
            .await
    }

    /// Serves the HTTP API over TLS with `tls`, giving each client `handshake_timeout` to finish
    /// the handshake.
    pub async fn serve_https(
        &self,
        id: NodeId,
        request_timeout: Duration,
        auth: node::auth::Auth,
        tls: Arc<rustls::ServerConfig>,
        handshake_timeout: Duration,
    ) -> SocketAddr {
        self.serve_core(
            id,
            request_timeout,
            node::config::DEFAULT_MAX_VALUE_BYTES,
            auth,
            Some((tls, handshake_timeout)),
        )
        .await
    }

    async fn serve_core(
        &self,
        id: NodeId,
        request_timeout: Duration,
        max_value_bytes: usize,
        auth: node::auth::Auth,
        tls: Option<(Arc<rustls::ServerConfig>, Duration)>,
    ) -> SocketAddr {
        let handle = &self.nodes[&id].handle;
        let state = AppState {
            command_tx: handle.command_tx.clone(),
            query_tx: handle.query_tx.clone(),
            admin_tx: handle.admin_tx.clone(),
            backup_tx: handle.backup_tx.clone(),
            snapshot_rx: handle.snapshot_rx.clone(),
            request_timeout,
            admin_timeout: request_timeout * 10,
            max_value_bytes,
            http_metrics: Default::default(),
            auth: std::sync::Arc::new(auth),
            session_timeout: None,
            certificates: Vec::new(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("local port should be bindable");
        let addr = listener.local_addr().unwrap();
        match tls {
            None => {
                tokio::spawn(async move {
                    let _ = axum::serve(listener, router(state)).await;
                });
            }
            Some((config, handshake_timeout)) => {
                let listener = node::tls::TlsListener::new(listener, config, handshake_timeout)
                    .expect("TLS listener starts");
                tokio::spawn(async move {
                    let _ = axum::serve(listener, router(state)).await;
                });
            }
        }
        addr
    }

    pub async fn put(&self, id: NodeId, key: &str, value: &str) -> ClientCommandResult {
        self.submit(id, key, value)
            .await
            .await
            .expect("cluster should respond")
    }

    /// Queues a write and returns at once with the receiver for its eventual
    /// result, so a test can have many writes in flight together.
    pub async fn submit(
        &self,
        id: NodeId,
        key: &str,
        value: &str,
    ) -> oneshot::Receiver<ClientCommandResult> {
        let (respond_to, receiver) = oneshot::channel();
        self.nodes[&id]
            .handle
            .command_tx
            .send(ClientCommand {
                command: Command::Put {
                    key: key.to_string(),
                    value: value.as_bytes().to_vec(),
                },
                respond_to,
            })
            .await
            .expect("command channel should be open");
        receiver
    }

    /// Whether node `id` is running (not crashed).
    pub fn is_running(&self, id: NodeId) -> bool {
        self.nodes.contains_key(&id)
    }

    /// Queues `command` at node `id` without waiting, and returns the receiver for its
    /// result. `None` if the node is down or its queue is full: either way nothing was
    /// accepted.
    pub fn try_submit(
        &self,
        id: NodeId,
        command: Command,
    ) -> Option<oneshot::Receiver<ClientCommandResult>> {
        let (respond_to, receiver) = oneshot::channel();
        self.nodes
            .get(&id)?
            .handle
            .command_tx
            .try_send(ClientCommand {
                command,
                respond_to,
            })
            .ok()?;
        Some(receiver)
    }

    /// Queues a read of `key` at node `id` without waiting; `None` if the node is down or
    /// its queue is full.
    pub fn try_query(&self, id: NodeId, key: &str) -> Option<oneshot::Receiver<QueryResult>> {
        self.try_read(id, Read::Key(key.to_string()))
    }

    /// The same for any kind of read.
    pub fn try_read(&self, id: NodeId, read: Read) -> Option<oneshot::Receiver<QueryResult>> {
        let (respond_to, receiver) = oneshot::channel();
        self.nodes
            .get(&id)?
            .handle
            .query_tx
            .try_send(ClientQuery { read, respond_to })
            .ok()?;
        Some(receiver)
    }

    /// Submits any command to node `id` and waits for its result.
    pub async fn submit_command(&self, id: NodeId, command: Command) -> ClientCommandResult {
        let (respond_to, receiver) = oneshot::channel();
        self.nodes[&id]
            .handle
            .command_tx
            .send(ClientCommand {
                command,
                respond_to,
            })
            .await
            .expect("command channel should be open");
        receiver.await.expect("cluster should respond")
    }

    /// Fires `count` writes at node `id` back to back and waits for all of them.
    /// They are all queued before the node gets a turn, which is exactly the load
    /// that group commit exists for.
    pub async fn put_many(&self, id: NodeId, count: usize) -> Vec<ClientCommandResult> {
        let mut receivers = Vec::with_capacity(count);
        for i in 0..count {
            receivers.push(self.submit(id, &format!("key-{i}"), "value").await);
        }
        let mut results = Vec::with_capacity(count);
        for receiver in receivers {
            results.push(receiver.await.expect("cluster should respond"));
        }
        results
    }

    pub async fn get(&self, id: NodeId, key: &str) -> QueryResult {
        let (respond_to, receiver) = oneshot::channel();
        self.nodes[&id]
            .handle
            .query_tx
            .send(ClientQuery {
                read: Read::Key(key.to_string()),
                respond_to,
            })
            .await
            .expect("query channel should be open");
        receiver.await.expect("cluster should respond")
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for node in self.nodes.values() {
            node.join.abort();
        }
        // Best effort: on Windows an aborted task may still hold its files open
        // for a moment, in which case the directory is simply left in %TEMP%.
        let _ = std::fs::remove_dir_all(&self.base_dir);
    }
}
