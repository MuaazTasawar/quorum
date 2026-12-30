use crate::disk::{
    Checkpoint, DiskData, DiskError, Everything, FrozenData, LastCheckpoint, Reading, Saved,
};
use crate::listing::{Listing, Page, Stored};
use crate::memory::MemoryData;
use crate::transaction::Transaction;
use raft_core::{ConfigChange, NodeId};
use serde::ser::Error as _;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// The most client sessions the state machine keeps. Registering one more evicts the session
/// used least recently (by log index), so every node evicts the same one. A constant, not a
/// setting: nodes with different limits would evict differently and their state would diverge.
pub const MAX_SESSIONS: usize = 50_000;

/// The most requests one session may have applied but not yet acknowledged (via
/// `first_unanswered`). Bounds the memory one client can make every node hold.
pub const MAX_UNACKNOWLEDGED_PER_SESSION: usize = 4096;

/// Idle sessions are looked for at most once per this much log time, so that 50,000 sessions
/// are not walked through for every write.
pub const SESSION_SWEEP_EVERY_MS: u64 = 1000;

/// The most keys one [`Command::ExpireKeys`] removes. Applying it is one step during which the
/// node does nothing else, however many keys expire at the same moment.
pub const MAX_EXPIRED_PER_ENTRY: usize = 1000;

/// The actual command a client issues, encoded into `LogEntry.command` bytes
/// at the raft-core layer. raft-core never inspects these - it only ever sees
/// opaque `Vec<u8>`. This is the bridge between "generic replicated log" and
/// "this specific KV application".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Put {
        key: String,
        value: Vec<u8>,
    },
    Delete {
        key: String,
    },
    /// A leader appends this immediately upon election (Raft paper §8), in
    /// its OWN current term. It changes nothing in the state machine - its
    /// only purpose is to give the new leader something from its current
    /// term to commit, which indirectly drags forward the commit index of
    /// every earlier entry the previous leader replicated but never got to
    /// mark committed before crashing (see cluster::become_leader).
    NoOp,
    /// Adds a voting member to the cluster. Takes effect on every node the moment
    /// the entry is appended to its log, not when it commits. `addr` is where the
    /// other nodes dial it. APPEND-ONLY enum: new variants go at the end, because
    /// the variant's position is part of the on-disk and on-wire encoding.
    AddNode {
        id: NodeId,
        addr: String,
    },
    /// Removes a voting member. Same timing rules as `AddNode`.
    RemoveNode {
        id: NodeId,
    },
    /// Opens a client session (Raft dissertation §6.3). The session's id is the log index
    /// of this entry, so it is unique and every node agrees on it.
    RegisterSession,
    /// A write made within a client session, so that a retried copy of it is applied at
    /// most once. `seq` numbers the client's requests (from 1); `first_unanswered` is the
    /// lowest `seq` the client has not yet had an answer for, so every request below it is
    /// settled and will never be sent again. `command` is a `Put`, a `Delete` or a
    /// `Transaction`.
    Session {
        client_id: u64,
        seq: u64,
        first_unanswered: u64,
        command: Box<Command>,
    },
    /// `command` (a `RegisterSession` or a `Session` write), stamped with the wall-clock time
    /// of the node that accepted it (`now_ms`, milliseconds since the Unix epoch) and how long
    /// a session may stay unused before it is closed (`idle_timeout_ms`).
    ///
    /// Time comes from the log, never from the applying node's clock, so every node closes
    /// the same sessions at the same entry. The state machine's clock only moves forward: a
    /// leader whose clock is behind its predecessor's does not move it back.
    Timed {
        now_ms: u64,
        idle_timeout_ms: u64,
        command: Box<Command>,
    },
    /// Checks and writes that take effect together or not at all.
    Transaction(Transaction),
    /// The same, for a transaction some of whose writes expire: by position in its writes, when
    /// (milliseconds since the Unix epoch, on the clock of the node that accepted it).
    ExpiringTransaction {
        transaction: Transaction,
        expires_at_ms: BTreeMap<u32, u64>,
    },
    /// Removes the keys that expired by `now_ms`, the time on the leader's clock, longest expired
    /// first and at most [`MAX_EXPIRED_PER_ENTRY`]. A key is there until such an entry is
    /// applied, whatever a node's own clock says, so it goes at the same place in the log on
    /// every node.
    ExpireKeys {
        now_ms: u64,
    },
    /// Every member supports this cluster version: from here on what it allows may be used (see
    /// `CLUSTER_VERSION`). Written only then, so no node that cannot read it ever has to.
    RaiseVersion {
        version: u32,
    },
}

/// What applying one log entry did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// Applied; for a `Put` or `Delete`, the value the key held before.
    Applied(Option<Vec<u8>>),
    /// A session request that was already applied (a retried copy): nothing changed.
    Duplicate,
    /// A transaction whose check at this position (from 0) did not hold, the first such.
    /// Nothing changed. A retried copy of it in a session gets the same answer.
    Conflict(u32),
    /// A session was opened with this id.
    SessionRegistered(u64),
    /// The request names a session the state machine does not have: never opened, or
    /// closed for being idle or to make room. Nothing changed; the client must open a new session.
    SessionUnknown,
    /// The session already holds as many unacknowledged requests as it may. Nothing changed.
    SessionFull,
}

/// One client's session: which of its requests have been applied.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientSession {
    /// Every request with a lower `seq` is settled: the client has its answer and will
    /// never send it again.
    pub floor: u64,
    /// The requests at or above `floor` that have been applied.
    pub applied: BTreeSet<u64>,
    /// The log index that last used this session; the least recently used is evicted.
    pub last_used: u64,
    /// The state machine's clock when this session was last used, or `None` if no time was
    /// known then (an entry from before `Timed`, or from a snapshot written before it). Such a
    /// session starts its idle count at the first sweep that sees it.
    pub last_active_ms: Option<u64>,
    /// The transactions at or above `floor` that were refused, with the position of the check
    /// that did not hold. Such a one changed nothing, but its client may have been told so: a
    /// late copy of it must not go through because the check holds by now.
    pub refused: BTreeMap<u64, u32>,
}

#[derive(Debug, thiserror::Error)]
pub enum CommandError {
    #[error("failed to encode command: {0}")]
    Encode(#[from] encoding::Error),
}

impl Command {
    /// The membership change this command stands for, if it is one. The key-value
    /// state machine ignores these; the consensus layer reads them straight out of
    /// the log to decide who is in the cluster.
    pub fn config_change(&self) -> Option<ConfigChange> {
        match self {
            Command::AddNode { id, addr } => Some(ConfigChange::Add {
                id: *id,
                addr: addr.clone(),
            }),
            Command::RemoveNode { id } => Some(ConfigChange::Remove { id: *id }),
            Command::Put { .. }
            | Command::Delete { .. }
            | Command::NoOp
            | Command::RegisterSession
            | Command::Session { .. }
            | Command::Timed { .. }
            | Command::Transaction(_)
            | Command::ExpiringTransaction { .. }
            | Command::ExpireKeys { .. }
            | Command::RaiseVersion { .. } => None,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, CommandError> {
        Ok(encoding::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CommandError> {
        Ok(encoding::from_slice(bytes)?)
    }
}

/// The state machine itself. Every node applies the *same* committed commands
/// in the *same* order, which is what gives the cluster a single consistent
/// view of the data despite running on N independent processes.
///
/// The client sessions are part of the state machine too: which retried requests to ignore
/// must be decided identically on every node, survive a change of leader, and travel in
/// snapshots.
///
/// The keys and values are in memory, or in a file on the disk with only the newest writes in
/// memory ([`crate::disk`]). Which it is makes no difference to what a command does.
///
/// The store can be **frozen** ([`freeze`](Self::freeze)): the state at that moment is handed
/// out to be written to disk by another thread while this one carries on applying entries.
/// Freezing copies no data. In memory, the map is shared as it is and left untouched; what
/// changes meanwhile is kept aside, and [`thaw`](Self::thaw) folds it back in. So what a
/// snapshot costs the node is proportional to what is written while it is taken, not to the
/// size of the state.
#[derive(Debug, Default)]
#[cfg_attr(test, derive(Deserialize), serde(from = "StateOwned"))]
pub struct KvStore {
    data: Data,
    /// Each behind its own `Arc`, so freezing copies pointers; at most `MAX_SESSIONS` of them.
    sessions: BTreeMap<u64, Arc<ClientSession>>,
    /// The latest time any `Timed` entry carried (milliseconds since the Unix epoch), 0 before
    /// the first. Part of the state: it decides which sessions are idle.
    clock_ms: u64,
    /// What the members of the cluster may write for each other; see `CLUSTER_VERSION`.
    cluster_version: u32,
    /// Sessions closed for being idle since this process started. Not part of the state.
    sessions_expired: u64,
    /// Keys removed for having expired since this process started. Not part of the state.
    keys_expired: u64,
}

#[derive(Debug)]
enum Data {
    Memory(MemoryData),
    Disk(Box<DiskData>),
}

impl Default for Data {
    fn default() -> Self {
        Data::Memory(MemoryData::default())
    }
}

/// The disk could not be read, or what is on it is damaged. The node cannot know what the state is
/// and must stop: going on would make its data differ from the other nodes'.
#[track_caller]
fn readable<T>(result: Result<T, DiskError>) -> T {
    match result {
        Ok(value) => value,
        Err(e) => {
            tracing::error!(error = %e, "cannot read the data on disk - halting node");
            panic!("fatal: cannot read the data on disk: {e}");
        }
    }
}

/// The state machine as it was when [`KvStore::freeze`] was called. Does not change, and can be
/// sent to another thread. Encodes to exactly the bytes the store itself would have.
#[derive(Debug, Serialize)]
pub struct FrozenState {
    data: FrozenKeys,
    sessions: BTreeMap<u64, Arc<ClientSession>>,
    clock_ms: u64,
    #[serde(skip_serializing_if = "not_raised")]
    cluster_version: u32,
}

impl FrozenState {
    pub(crate) fn cluster_version(&self) -> u32 {
        self.cluster_version
    }
}

/// A state encodes its cluster version only if there is one: until then it is the same, byte for
/// byte, as from the builds that did not know of it, which must be able to read it.
pub(crate) fn not_raised(cluster_version: &u32) -> bool {
    *cluster_version == 0
}

#[derive(Debug)]
enum FrozenKeys {
    Memory(Arc<BTreeMap<String, Stored>>),
    Disk(Box<FrozenData>),
}

impl Serialize for FrozenKeys {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            FrozenKeys::Memory(data) => data.serialize(serializer),
            FrozenKeys::Disk(data) => data.everything().serialize(serializer),
        }
    }
}

/// What a test decodes a store from: the same fields, in the same order, as `FrozenState` before
/// the cluster version is raised. (Snapshots are read piece by piece: see `read_state`.)
#[cfg(test)]
#[derive(Deserialize)]
struct StateOwned {
    data: BTreeMap<String, Stored>,
    sessions: BTreeMap<u64, Arc<ClientSession>>,
    clock_ms: u64,
}

#[cfg(test)]
impl From<StateOwned> for KvStore {
    fn from(state: StateOwned) -> Self {
        Self::from_parts(state.data, state.sessions, state.clock_ms, 0)
    }
}

impl Serialize for KvStore {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct State<'a, D> {
            data: &'a D,
            sessions: &'a BTreeMap<u64, Arc<ClientSession>>,
            clock_ms: u64,
            #[serde(skip_serializing_if = "not_raised")]
            cluster_version: u32,
        }
        let (sessions, clock_ms) = (&self.sessions, self.clock_ms);
        let cluster_version = self.cluster_version;
        match &self.data {
            Data::Memory(data) => State {
                data: &data.whole(),
                sessions,
                clock_ms,
                cluster_version,
            }
            .serialize(serializer),
            Data::Disk(data) => data
                .with_everything(|data: &Everything| {
                    State {
                        data,
                        sessions,
                        clock_ms,
                        cluster_version,
                    }
                    .serialize(serializer)
                })
                .map_err(S::Error::custom)?,
        }
    }
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// A store in memory. `sessions` is empty, and `clock_ms` and `cluster_version` are 0, in a
    /// snapshot written before there were any.
    pub(crate) fn from_parts(
        data: BTreeMap<String, Stored>,
        sessions: BTreeMap<u64, Arc<ClientSession>>,
        clock_ms: u64,
        cluster_version: u32,
    ) -> Self {
        Self {
            data: Data::Memory(MemoryData::new(data)),
            sessions,
            clock_ms,
            cluster_version,
            ..Self::default()
        }
    }

    pub(crate) fn on_disk(
        data: DiskData,
        sessions: BTreeMap<u64, Arc<ClientSession>>,
        clock_ms: u64,
        cluster_version: u32,
    ) -> Self {
        Self {
            data: Data::Disk(Box::new(data)),
            sessions,
            clock_ms,
            cluster_version,
            ..Self::default()
        }
    }

    pub(crate) fn disk(&self) -> Option<&DiskData> {
        match &self.data {
            Data::Memory(_) => None,
            Data::Disk(data) => Some(data),
        }
    }

    /// Whether the keys and values are on the disk.
    pub fn is_on_disk(&self) -> bool {
        self.disk().is_some()
    }

    /// The store is this node's state from now on: its data file, if it has one, stays when the
    /// store is dropped.
    pub fn keep_file(&self) {
        if let Some(data) = self.disk() {
            data.file().keep();
        }
    }

    /// The store has been replaced: its data file is deleted once nobody reads it any more.
    pub fn retire_file(&self) {
        if let Some(data) = self.disk() {
            data.file().retire();
        }
    }

    /// Hands out the state as it is now, for another thread to write to disk, and keeps later
    /// changes aside until [`thaw`](Self::thaw). Freezing again starts a new frozen state.
    pub fn freeze(&mut self) -> FrozenState {
        let data = match &mut self.data {
            Data::Memory(data) => FrozenKeys::Memory(data.freeze()),
            Data::Disk(data) => FrozenKeys::Disk(Box::new(readable(data.freeze()))),
        };
        FrozenState {
            data,
            sessions: self.sessions.clone(),
            clock_ms: self.clock_ms,
            cluster_version: self.cluster_version,
        }
    }

    /// Folds what changed since [`freeze`](Self::freeze) back into the state. Drop the
    /// `FrozenState` first: while it is alive the whole map has to be copied to change it.
    /// Does nothing if the store is not frozen, or on the disk: there a
    /// [checkpoint](Self::checkpointed) takes care of that.
    pub fn thaw(&mut self) {
        if let Data::Memory(data) = &mut self.data {
            data.thaw();
        }
    }

    /// Whether changes are being kept aside, between `freeze` and `thaw`.
    pub fn is_frozen(&self) -> bool {
        matches!(&self.data, Data::Memory(data) if data.is_frozen())
    }

    /// Freezes the state to bring the data file up to it. `None` for a store in memory.
    pub fn begin_checkpoint(&mut self) -> Option<Checkpoint> {
        let Data::Disk(data) = &mut self.data else {
            return None;
        };
        Some(Checkpoint {
            data: readable(data.freeze()),
            file: data.file().clone(),
            sessions: self.sessions.clone(),
            clock_ms: self.clock_ms,
            cluster_version: self.cluster_version,
        })
    }

    /// A checkpoint of this store is on the disk. Returns what is no longer needed in memory:
    /// freeing it takes a while.
    pub fn checkpointed(&mut self, saved: &Saved) -> Option<impl Send + 'static> {
        match &mut self.data {
            Data::Memory(_) => None,
            Data::Disk(data) => Some(data.checkpointed(saved)),
        }
    }

    /// The last checkpoint, to be sent to another node. `None` for a store in memory.
    pub fn last_checkpoint(&self) -> Option<LastCheckpoint> {
        self.disk().map(|data| LastCheckpoint(data.file().clone()))
    }

    /// How much was written since the last checkpoint and is held in memory until the next, in
    /// bytes. 0 for a store in memory.
    pub fn unsaved_bytes(&self) -> usize {
        self.disk().map_or(0, DiskData::unsaved_bytes)
    }

    /// About how large a snapshot of the last checkpoint is. `None` for a store in memory.
    pub fn checkpoint_bytes(&self) -> Option<u64> {
        self.disk().map(|data| data.totals().data_bytes)
    }

    /// The size of the data file. `None` for a store in memory.
    pub fn data_file_bytes(&self) -> Option<u64> {
        self.disk().map(DiskData::file_bytes)
    }

    /// Sets (`Some`) or deletes (`None`) a key. Returns the value it held before, but only if the
    /// data is in memory: on the disk that would cost a read for every write.
    fn write(&mut self, key: &str, value: Option<Vec<u8>>) -> Option<Vec<u8>> {
        self.write_expiring(key, value, 0)
    }

    /// The same, for a value that expires at `expires_at_ms` (0: never). Whatever is written
    /// replaces the key's earlier expiry too, and a key that is deleted has none.
    fn write_expiring(
        &mut self,
        key: &str,
        value: Option<Vec<u8>>,
        expires_at_ms: u64,
    ) -> Option<Vec<u8>> {
        let written = value.map(|value| Stored {
            value,
            expires_at_ms,
        });
        match &mut self.data {
            Data::Memory(data) => data.write(key, written),
            Data::Disk(data) => {
                data.write(key, written);
                None
            }
        }
    }

    fn first_expired(&mut self, now_ms: u64) -> Option<String> {
        match &mut self.data {
            Data::Memory(data) => data.first_expired(now_ms),
            Data::Disk(data) => readable(data.first_expired(now_ms)),
        }
    }

    /// Whether a key expired by `now_ms` and is still there.
    pub fn has_expired(&mut self, now_ms: u64) -> bool {
        self.first_expired(now_ms).is_some()
    }

    /// Removes what expired by `now_ms`, as [`Command::ExpireKeys`] says.
    fn expire_keys(&mut self, now_ms: u64) {
        for _ in 0..MAX_EXPIRED_PER_ENTRY {
            let Some(key) = self.first_expired(now_ms) else {
                return;
            };
            self.write(&key, None);
            self.keys_expired += 1;
        }
    }

    /// Applies a single committed command. Only ever called with commands
    /// that have already reached Raft's commit_index (i.e. replicated to a
    /// majority) - applying an uncommitted command would let a node expose
    /// data that could still be rolled back if that leader fails before
    /// committing.
    ///
    /// Returns the key's previous value for a `Put` or `Delete`. Session commands need
    /// the entry's log index: use [`apply_entry`](Self::apply_entry) for those.
    pub fn apply(&mut self, command: &Command) -> Option<Vec<u8>> {
        match self.apply_entry(0, command) {
            ApplyOutcome::Applied(previous) => previous,
            _ => None,
        }
    }

    /// Applies the committed command at log index `index` and says what that did.
    pub fn apply_entry(&mut self, index: u64, command: &Command) -> ApplyOutcome {
        match command {
            Command::Put { key, value } => {
                ApplyOutcome::Applied(self.write(key, Some(value.clone())))
            }
            Command::Delete { key } => ApplyOutcome::Applied(self.write(key, None)),
            Command::Transaction(transaction) => {
                self.apply_transaction(transaction, &BTreeMap::new())
            }
            Command::ExpiringTransaction {
                transaction,
                expires_at_ms,
            } => self.apply_transaction(transaction, expires_at_ms),
            Command::ExpireKeys { now_ms } => {
                self.expire_keys(*now_ms);
                ApplyOutcome::Applied(None)
            }
            Command::RaiseVersion { version } => {
                self.cluster_version = self.cluster_version.max(*version);
                ApplyOutcome::Applied(None)
            }
            // Membership is not key-value state; the node reads it from the log.
            Command::NoOp | Command::AddNode { .. } | Command::RemoveNode { .. } => {
                ApplyOutcome::Applied(None)
            }
            Command::RegisterSession => self.register_session(index),
            Command::Session {
                client_id,
                seq,
                first_unanswered,
                command,
            } => self.apply_in_session(index, *client_id, *seq, *first_unanswered, command),
            Command::Timed {
                now_ms,
                idle_timeout_ms,
                command,
            } => {
                let before = self.clock_ms;
                self.clock_ms = self.clock_ms.max(*now_ms);
                if self.clock_ms / SESSION_SWEEP_EVERY_MS != before / SESSION_SWEEP_EVERY_MS {
                    self.expire_idle_sessions(*idle_timeout_ms);
                }
                self.apply_entry(index, command)
            }
        }
    }

    /// Every check is made before anything is written. `expires_at_ms` names the writes that
    /// expire, by position.
    fn apply_transaction(
        &mut self,
        transaction: &Transaction,
        expires_at_ms: &BTreeMap<u32, u64>,
    ) -> ApplyOutcome {
        let failed = transaction
            .checks
            .iter()
            .position(|check| !check.expected.holds(self.value(&check.key).as_deref()));
        if let Some(position) = failed {
            return ApplyOutcome::Conflict(position as u32);
        }
        for (position, write) in (0u32..).zip(&transaction.writes) {
            let expires = expires_at_ms.get(&position).copied().unwrap_or(0);
            self.write_expiring(&write.key, write.value.clone(), expires);
        }
        ApplyOutcome::Applied(None)
    }

    /// The time to record as a session's last use: the clock, once any time is known.
    fn now(&self) -> Option<u64> {
        (self.clock_ms > 0).then_some(self.clock_ms)
    }

    /// Closes every session unused for longer than `idle_timeout_ms` of log time (0 closes
    /// none). A session with no recorded time starts its count now.
    fn expire_idle_sessions(&mut self, idle_timeout_ms: u64) {
        let now = self.clock_ms;
        let before = self.sessions.len();
        if idle_timeout_ms > 0 {
            self.sessions.retain(|_, session| {
                session
                    .last_active_ms
                    .is_none_or(|at| now.saturating_sub(at) <= idle_timeout_ms)
            });
        }
        self.sessions_expired += (before - self.sessions.len()) as u64;
        for session in self.sessions.values_mut() {
            if session.last_active_ms.is_none() {
                Arc::make_mut(session).last_active_ms = Some(now);
            }
        }
    }

    fn register_session(&mut self, index: u64) -> ApplyOutcome {
        if self.sessions.len() >= MAX_SESSIONS {
            // Least recently used first; ties (impossible in practice) by the lower id.
            // Deterministic, so every node evicts the same session.
            if let Some(oldest) = self
                .sessions
                .iter()
                .min_by_key(|(id, s)| (s.last_used, **id))
                .map(|(id, _)| *id)
            {
                self.sessions.remove(&oldest);
            }
        }
        self.sessions.insert(
            index,
            Arc::new(ClientSession {
                floor: 1,
                applied: BTreeSet::new(),
                last_used: index,
                last_active_ms: self.now(),
                refused: BTreeMap::new(),
            }),
        );
        ApplyOutcome::SessionRegistered(index)
    }

    fn apply_in_session(
        &mut self,
        index: u64,
        client_id: u64,
        seq: u64,
        first_unanswered: u64,
        command: &Command,
    ) -> ApplyOutcome {
        let Some(session) = self.sessions.get_mut(&client_id) else {
            return ApplyOutcome::SessionUnknown;
        };
        // Copied first if a frozen state still shares it: one session, never all of them.
        let session = Arc::make_mut(session);
        session.last_used = index;
        session.last_active_ms = (self.clock_ms > 0).then_some(self.clock_ms);
        // Everything below `first_unanswered` is settled for good: forget it.
        if first_unanswered > session.floor {
            session.floor = first_unanswered;
            session.applied = session.applied.split_off(&first_unanswered);
            session.refused = session.refused.split_off(&first_unanswered);
        }
        // Below the floor: the client already has its answer, so this can only be a stale
        // copy of a request that was handled. Above it: applied once already, or not yet.
        if seq < session.floor || session.applied.contains(&seq) {
            return ApplyOutcome::Duplicate;
        }
        if let Some(position) = session.refused.get(&seq) {
            return ApplyOutcome::Conflict(*position);
        }
        if session.applied.len() + session.refused.len() >= MAX_UNACKNOWLEDGED_PER_SESSION {
            return ApplyOutcome::SessionFull;
        }
        let outcome = match command {
            Command::Put { key, value } => {
                ApplyOutcome::Applied(self.write(key, Some(value.clone())))
            }
            Command::Delete { key } => ApplyOutcome::Applied(self.write(key, None)),
            Command::Transaction(transaction) => {
                self.apply_transaction(transaction, &BTreeMap::new())
            }
            Command::ExpiringTransaction {
                transaction,
                expires_at_ms,
            } => self.apply_transaction(transaction, expires_at_ms),
            // Only key-value writes travel in a session; anything else is refused before
            // it is logged, and changes nothing if it ever got here.
            _ => ApplyOutcome::Applied(None),
        };
        if let Some(session) = self.sessions.get_mut(&client_id).map(Arc::make_mut) {
            if let ApplyOutcome::Conflict(position) = outcome {
                session.refused.insert(seq, position);
            } else {
                session.applied.insert(seq);
            }
        }
        outcome
    }

    #[cfg(test)]
    pub(crate) fn sessions(&self) -> BTreeMap<u64, Arc<ClientSession>> {
        self.sessions.clone()
    }

    /// How many client sessions are open.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Sessions closed for being idle since this process started.
    pub fn sessions_expired(&self) -> u64 {
        self.sessions_expired
    }

    /// What the members of the cluster may write for each other; see `CLUSTER_VERSION`.
    pub fn cluster_version(&self) -> u32 {
        self.cluster_version
    }

    /// The latest time a `Timed` entry carried, in milliseconds since the Unix epoch (0 if none).
    pub fn clock_ms(&self) -> u64 {
        self.clock_ms
    }

    /// The session with this id, if it is open.
    pub fn session(&self, client_id: u64) -> Option<&ClientSession> {
        self.sessions.get(&client_id).map(Arc::as_ref)
    }

    fn value(&self, key: &str) -> Option<Cow<'_, [u8]>> {
        match &self.data {
            Data::Memory(data) => data.get(key).map(|value| Cow::Borrowed(value.as_slice())),
            Data::Disk(data) => readable(data.get(key)).map(Cow::Owned),
        }
    }

    /// The value of a key. Waits for the disk if it has to: see [`begin_get`](Self::begin_get).
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.value(key).map(Cow::into_owned)
    }

    /// The value of a key as it is now, or what is left to do to get it from the disk.
    pub fn begin_get(&self, key: &str) -> Reading<Option<Vec<u8>>> {
        match &self.data {
            Data::Memory(data) => Reading::Done(data.get(key).cloned()),
            Data::Disk(data) => readable(data.begin_get(key)),
        }
    }

    /// One page of the keys that start with a prefix. Waits for the disk if it has to.
    pub fn list(&self, listing: &Listing) -> Page {
        readable(self.begin_list(listing).finish())
    }

    /// The same page as it is now, or what is left to do to get it from the disk.
    pub fn begin_list(&self, listing: &Listing) -> Reading<Page> {
        match &self.data {
            Data::Memory(data) => Reading::Done(data.list(listing)),
            Data::Disk(data) => readable(data.begin_list(listing)),
        }
    }

    /// How many keys expire some day. On the disk: as of the last checkpoint.
    pub fn expiring_count(&self) -> usize {
        match &self.data {
            Data::Memory(data) => data.expiring_count(),
            Data::Disk(data) => data.totals().expiring as usize,
        }
    }

    /// Keys removed for having expired since this process started.
    pub fn keys_expired(&self) -> u64 {
        self.keys_expired
    }

    /// How many keys there are. On the disk: as of the last checkpoint, because finding out
    /// whether a write added a key would cost a read.
    pub fn len(&self) -> usize {
        match &self.data {
            Data::Memory(data) => data.len(),
            Data::Disk(data) => data.totals().keys as usize,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_round_trips_through_encode_decode() {
        let encoded = Command::NoOp.encode().unwrap();
        let decoded = Command::decode(&encoded).unwrap();
        assert!(matches!(decoded, Command::NoOp));
    }

    #[test]
    fn applying_noop_changes_nothing() {
        let mut store = KvStore::new();
        store.apply(&Command::Put {
            key: "k".into(),
            value: b"v".to_vec(),
        });
        assert_eq!(store.len(), 1);

        let result = store.apply(&Command::NoOp);
        assert!(result.is_none());
        assert_eq!(store.len(), 1); // untouched
        assert_eq!(store.get("k"), Some(b"v".to_vec()));
    }

    #[test]
    fn membership_commands_round_trip() {
        let add = Command::AddNode {
            id: 4,
            addr: "node4:7000".into(),
        };
        let decoded = Command::decode(&add.encode().unwrap()).unwrap();
        assert_eq!(
            decoded.config_change(),
            Some(ConfigChange::Add {
                id: 4,
                addr: "node4:7000".into()
            })
        );
        let remove = Command::RemoveNode { id: 2 };
        let decoded = Command::decode(&remove.encode().unwrap()).unwrap();
        assert_eq!(
            decoded.config_change(),
            Some(ConfigChange::Remove { id: 2 })
        );
    }

    #[test]
    fn only_membership_commands_are_config_changes() {
        assert!(Command::NoOp.config_change().is_none());
        assert!(Command::Put {
            key: "k".into(),
            value: vec![]
        }
        .config_change()
        .is_none());
        assert!(Command::Delete { key: "k".into() }
            .config_change()
            .is_none());
    }

    #[test]
    fn membership_commands_leave_the_key_value_state_alone() {
        let mut store = KvStore::new();
        store.apply(&Command::Put {
            key: "k".into(),
            value: b"v".to_vec(),
        });
        assert!(store
            .apply(&Command::AddNode {
                id: 4,
                addr: "x:1".into()
            })
            .is_none());
        assert!(store.apply(&Command::RemoveNode { id: 4 }).is_none());
        assert_eq!(store.len(), 1);
    }

    fn put(key: &str, value: &str) -> Command {
        Command::Put {
            key: key.into(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn in_session(client_id: u64, seq: u64, first_unanswered: u64, command: Command) -> Command {
        Command::Session {
            client_id,
            seq,
            first_unanswered,
            command: Box::new(command),
        }
    }

    fn timed(now_ms: u64, command: Command) -> Command {
        Command::Timed {
            now_ms,
            idle_timeout_ms: 60_000,
            command: Box::new(command),
        }
    }

    #[test]
    fn an_idle_session_is_closed_by_log_time_and_a_used_one_is_kept() {
        let mut store = KvStore::new();
        let t0 = 1_700_000_000_000;
        store.apply_entry(1, &timed(t0, Command::RegisterSession));
        store.apply_entry(2, &timed(t0, Command::RegisterSession));
        // Session 2 is used 50 s later; session 1 is not.
        store.apply_entry(3, &timed(t0 + 50_000, in_session(2, 1, 1, put("k", "v"))));
        store.apply_entry(4, &timed(t0 + 61_000, Command::RegisterSession));
        assert!(store.session(1).is_none(), "idle for 61 s");
        assert!(store.session(2).is_some() && store.session(4).is_some());
        assert_eq!(store.sessions_expired(), 1);
        assert_eq!(
            store.apply_entry(5, &timed(t0 + 62_000, in_session(1, 1, 1, put("k", "x")))),
            ApplyOutcome::SessionUnknown
        );
        // A leader whose clock is behind does not move the clock back.
        store.apply_entry(6, &timed(t0, Command::RegisterSession));
        assert_eq!(store.clock_ms(), t0 + 62_000);
    }

    #[test]
    fn a_session_with_no_known_time_starts_counting_at_the_first_sweep() {
        let mut store = KvStore::new();
        let t0 = 1_700_000_000_000;
        store.apply_entry(1, &Command::RegisterSession);
        assert_eq!(store.session(1).unwrap().last_active_ms, None);
        store.apply_entry(2, &timed(t0, Command::RegisterSession));
        assert_eq!(store.session(1).unwrap().last_active_ms, Some(t0));
        store.apply_entry(3, &timed(t0 + 61_000, Command::RegisterSession));
        assert!(store.session(1).is_none());
    }

    #[test]
    fn a_session_is_named_after_the_index_that_registered_it() {
        let mut store = KvStore::new();
        assert_eq!(
            store.apply_entry(7, &Command::RegisterSession),
            ApplyOutcome::SessionRegistered(7)
        );
        assert_eq!(store.session_count(), 1);
        assert!(store.session(7).is_some());
    }

    #[test]
    fn a_retried_request_is_applied_once() {
        let mut store = KvStore::new();
        store.apply_entry(1, &Command::RegisterSession);
        let first = in_session(1, 1, 1, put("k", "a"));
        assert_eq!(store.apply_entry(2, &first), ApplyOutcome::Applied(None));
        // Someone else writes the key, then the retried copy of the first write commits.
        store.apply_entry(3, &put("k", "b"));
        assert_eq!(store.apply_entry(4, &first), ApplyOutcome::Duplicate);
        assert_eq!(
            store.get("k"),
            Some(b"b".to_vec()),
            "the retry must not undo b"
        );
    }

    #[test]
    fn concurrent_requests_of_one_session_may_commit_in_any_order() {
        let mut store = KvStore::new();
        store.apply_entry(1, &Command::RegisterSession);
        // Requests 2 and 1 were in flight together; 2 commits first.
        assert_eq!(
            store.apply_entry(2, &in_session(1, 2, 1, put("b", "2"))),
            ApplyOutcome::Applied(None)
        );
        assert_eq!(
            store.apply_entry(3, &in_session(1, 1, 1, put("a", "1"))),
            ApplyOutcome::Applied(None),
            "a lower seq arriving later is not a duplicate"
        );
        assert_eq!(
            store.apply_entry(4, &in_session(1, 2, 1, put("b", "x"))),
            ApplyOutcome::Duplicate
        );
        assert_eq!(store.get("b"), Some(b"2".to_vec()));
    }

    #[test]
    fn acknowledged_requests_are_forgotten_and_stale_copies_ignored() {
        let mut store = KvStore::new();
        store.apply_entry(1, &Command::RegisterSession);
        for seq in 1..=3 {
            store.apply_entry(1 + seq, &in_session(1, seq, seq, put("k", "v")));
        }
        // The client has answers for 1..=3: request 4 says so.
        store.apply_entry(5, &in_session(1, 4, 4, put("k", "4")));
        let session = store.session(1).unwrap();
        assert_eq!(session.floor, 4);
        assert_eq!(session.applied, BTreeSet::from([4]));
        // A stale copy of request 2 turning up now changes nothing.
        assert_eq!(
            store.apply_entry(6, &in_session(1, 2, 2, put("k", "stale"))),
            ApplyOutcome::Duplicate
        );
        assert_eq!(store.get("k"), Some(b"4".to_vec()));
        // The floor never moves back.
        store.apply_entry(7, &in_session(1, 5, 2, put("k", "5")));
        assert_eq!(store.session(1).unwrap().floor, 4);
    }

    #[test]
    fn a_request_in_an_unknown_session_changes_nothing() {
        let mut store = KvStore::new();
        assert_eq!(
            store.apply_entry(1, &in_session(99, 1, 1, put("k", "v"))),
            ApplyOutcome::SessionUnknown
        );
        assert!(store.get("k").is_none());
    }

    #[test]
    fn sessions_of_different_clients_are_separate() {
        let mut store = KvStore::new();
        store.apply_entry(1, &Command::RegisterSession);
        store.apply_entry(2, &Command::RegisterSession);
        store.apply_entry(3, &in_session(1, 1, 1, put("a", "1")));
        assert_eq!(
            store.apply_entry(4, &in_session(2, 1, 1, put("b", "1"))),
            ApplyOutcome::Applied(None),
            "the same seq in another session is a different request"
        );
    }

    #[test]
    fn a_session_holds_a_bounded_number_of_unacknowledged_requests() {
        let mut store = KvStore::new();
        store.apply_entry(1, &Command::RegisterSession);
        let max = MAX_UNACKNOWLEDGED_PER_SESSION as u64;
        for seq in 1..=max {
            assert!(matches!(
                store.apply_entry(1 + seq, &in_session(1, seq, 1, put("k", "v"))),
                ApplyOutcome::Applied(_)
            ));
        }
        assert_eq!(
            store.apply_entry(max + 2, &in_session(1, max + 1, 1, put("k", "over"))),
            ApplyOutcome::SessionFull
        );
        assert_eq!(store.get("k"), Some(b"v".to_vec()));
        // Acknowledging frees room.
        assert!(matches!(
            store.apply_entry(max + 3, &in_session(1, max + 1, max + 1, put("k", "ok"))),
            ApplyOutcome::Applied(_)
        ));
    }

    #[test]
    fn the_least_recently_used_session_is_evicted_when_full() {
        let mut store = KvStore::new();
        for index in 1..=MAX_SESSIONS as u64 {
            store.apply_entry(index, &Command::RegisterSession);
        }
        let next = MAX_SESSIONS as u64 + 1;
        // Session 1 is used, so session 2 is now the least recently used.
        store.apply_entry(next, &in_session(1, 1, 1, put("k", "v")));
        store.apply_entry(next + 1, &Command::RegisterSession);
        assert_eq!(store.session_count(), MAX_SESSIONS);
        assert!(store.session(1).is_some());
        assert!(store.session(2).is_none(), "the least recently used goes");
        assert!(store.session(next + 1).is_some());
        assert_eq!(
            store.apply_entry(next + 2, &in_session(2, 1, 1, put("k", "x"))),
            ApplyOutcome::SessionUnknown
        );
    }

    #[test]
    fn session_commands_round_trip_and_are_not_config_changes() {
        let command = in_session(5, 2, 1, Command::Delete { key: "k".into() });
        assert_eq!(
            Command::decode(&command.encode().unwrap()).unwrap(),
            command
        );
        assert!(command.config_change().is_none());
        assert!(Command::RegisterSession.config_change().is_none());
    }

    /// Existing logs on disk must still decode: the original variants keep their
    /// positions in the encoding. (The encoding has the variant index first.)
    #[test]
    fn the_original_command_encodings_are_unchanged() {
        assert_eq!(
            Command::Put {
                key: String::new(),
                value: vec![]
            }
            .encode()
            .unwrap()[..4],
            [0, 0, 0, 0]
        );
        assert_eq!(
            Command::Delete { key: String::new() }.encode().unwrap()[..4],
            [1, 0, 0, 0]
        );
        assert_eq!(Command::NoOp.encode().unwrap(), vec![2, 0, 0, 0]);
        assert_eq!(
            Command::AddNode {
                id: 0,
                addr: String::new()
            }
            .encode()
            .unwrap()[..4],
            [3, 0, 0, 0]
        );
        assert_eq!(
            Command::RemoveNode { id: 0 }.encode().unwrap()[..4],
            [4, 0, 0, 0]
        );
        assert_eq!(Command::RegisterSession.encode().unwrap(), vec![5, 0, 0, 0]);
        assert_eq!(
            in_session(0, 0, 0, Command::NoOp).encode().unwrap()[..4],
            [6, 0, 0, 0]
        );
    }

    // ---- freezing ------------------------------------------------------------

    fn set(store: &mut KvStore, key: &str, value: &str) -> Option<Vec<u8>> {
        store.apply(&Command::Put {
            key: key.into(),
            value: value.into(),
        })
    }

    fn delete(store: &mut KvStore, key: &str) -> Option<Vec<u8>> {
        store.apply(&Command::Delete { key: key.into() })
    }

    /// What a frozen state holds, read back the way a snapshot is.
    fn decoded(frozen: &FrozenState) -> KvStore {
        encoding::from_slice(&encoding::to_vec(frozen).unwrap()).unwrap()
    }

    #[test]
    fn a_frozen_state_stays_as_it_was_while_the_store_moves_on() {
        let mut store = KvStore::new();
        for key in ["kept", "changed", "deleted"] {
            set(&mut store, key, "old");
        }
        let frozen = store.freeze();

        // The store answers with what is written meanwhile, previous values included.
        assert_eq!(set(&mut store, "changed", "new"), Some(b"old".to_vec()));
        assert_eq!(set(&mut store, "changed", "newer"), Some(b"new".to_vec()));
        assert_eq!(delete(&mut store, "deleted"), Some(b"old".to_vec()));
        assert_eq!(delete(&mut store, "deleted"), None);
        assert_eq!(set(&mut store, "added", "x"), None);
        assert_eq!(delete(&mut store, "never-there"), None);
        let check = |store: &KvStore| {
            assert_eq!(store.get("kept"), Some(b"old".to_vec()));
            assert_eq!(store.get("changed"), Some(b"newer".to_vec()));
            assert_eq!(store.get("deleted"), None);
            assert_eq!(store.get("added"), Some(b"x".to_vec()));
            assert_eq!(store.len(), 3);
        };
        check(&store);

        // The frozen state holds none of it.
        let then = decoded(&frozen);
        assert_eq!(then.len(), 3);
        assert_eq!(then.get("changed"), Some(b"old".to_vec()));
        assert_eq!(then.get("deleted"), Some(b"old".to_vec()));
        assert_eq!(then.get("added"), None);

        // Encoding the store itself mid-freeze includes everything.
        check(&encoding::from_slice(&encoding::to_vec(&store).unwrap()).unwrap());

        drop(frozen);
        store.thaw();
        assert!(!store.is_frozen());
        check(&store);
        store.thaw(); // harmless when not frozen
        check(&store);
    }

    fn map_of(store: &KvStore) -> *const BTreeMap<String, Stored> {
        match &store.data {
            Data::Memory(data) => Arc::as_ptr(&data.data),
            Data::Disk(_) => unreachable!(),
        }
    }

    #[test]
    fn freezing_and_thawing_copy_no_data() {
        let mut store = KvStore::new();
        set(&mut store, "a", "1");
        let map = map_of(&store);
        let frozen = store.freeze();
        assert!(
            matches!(&frozen.data, FrozenKeys::Memory(data) if Arc::as_ptr(data) == map),
            "shared, not copied"
        );
        set(&mut store, "b", "2");
        assert_eq!(map_of(&store), map, "nor copied by a write");
        drop(frozen);
        store.thaw();
        assert_eq!(map_of(&store), map);
        assert_eq!(store.len(), 2);
    }

    #[test]
    fn sessions_are_frozen_too() {
        let mut store = KvStore::new();
        store.apply_entry(5, &Command::RegisterSession);
        let request = |seq| Command::Session {
            client_id: 5,
            seq,
            first_unanswered: 1,
            command: Box::new(Command::Put {
                key: "k".into(),
                value: vec![seq as u8],
            }),
        };
        store.apply_entry(6, &request(1));
        let frozen = store.freeze();
        store.apply_entry(7, &request(2));
        store.apply_entry(8, &Command::RegisterSession);

        let then = decoded(&frozen);
        assert_eq!(then.session_count(), 1);
        assert_eq!(then.session(5).unwrap().applied, BTreeSet::from([1]));
        assert_eq!(then.session(5).unwrap().last_used, 6);
        assert_eq!(store.session_count(), 2);
        assert_eq!(store.session(5).unwrap().applied, BTreeSet::from([1, 2]));
        assert_eq!(
            store.apply_entry(9, &request(2)),
            ApplyOutcome::Duplicate,
            "a write made while frozen is remembered"
        );
    }

    #[test]
    fn thawing_while_the_frozen_state_is_still_held_is_slower_but_right() {
        let mut store = KvStore::new();
        set(&mut store, "a", "1");
        let frozen = store.freeze();
        set(&mut store, "a", "2");
        store.thaw();
        assert_eq!(store.get("a"), Some(b"2".to_vec()));
        assert_eq!(decoded(&frozen).get("a"), Some(b"1".to_vec()));
    }

    // ---- transactions --------------------------------------------------------------

    use crate::transaction::{Check, Expected, Write};

    fn value(text: &str) -> Expected {
        Expected::Value(text.as_bytes().to_vec())
    }

    fn transaction(checks: &[(&str, Expected)], writes: &[(&str, Option<&str>)]) -> Command {
        Command::Transaction(Transaction {
            checks: checks
                .iter()
                .map(|(key, expected)| Check {
                    key: key.to_string(),
                    expected: expected.clone(),
                })
                .collect(),
            writes: writes
                .iter()
                .map(|(key, value)| Write {
                    key: key.to_string(),
                    value: value.map(|v| v.as_bytes().to_vec()),
                })
                .collect(),
        })
    }

    fn text(store: &KvStore, key: &str) -> Option<String> {
        store.get(key).map(|v| String::from_utf8(v).unwrap())
    }

    /// In both states a store can be in: as it is, and frozen for a snapshot.
    #[test]
    fn a_transaction_makes_all_its_writes_or_none() {
        for frozen in [false, true] {
            let mut store = KvStore::new();
            store.apply(&transaction(&[], &[("a", Some("1")), ("b", Some("2"))]));
            let state = frozen.then(|| store.freeze());
            let move_on = transaction(
                &[("a", value("1")), ("c", Expected::Absent)],
                &[("a", None), ("b", Some("3")), ("c", Some("1"))],
            );
            assert_eq!(store.apply_entry(1, &move_on), ApplyOutcome::Applied(None));
            assert_eq!(text(&store, "a"), None);
            assert_eq!(text(&store, "b").as_deref(), Some("3"));
            assert_eq!(text(&store, "c").as_deref(), Some("1"));
            // Only the last check fails, and by its position: nothing at all is written.
            let refused = transaction(
                &[
                    ("b", Expected::Present),
                    ("a", Expected::Absent),
                    ("c", value("2")),
                ],
                &[("a", Some("x")), ("b", None)],
            );
            assert_eq!(store.apply_entry(2, &refused), ApplyOutcome::Conflict(2));
            assert_eq!(text(&store, "a"), None);
            assert_eq!(text(&store, "b").as_deref(), Some("3"));
            drop(state);
            store.thaw();
            assert_eq!(text(&store, "b").as_deref(), Some("3"));
            assert_eq!(store.len(), 2);
        }
    }

    #[test]
    fn a_retried_transaction_gets_its_first_answer_and_is_not_made_again() {
        let mut store = KvStore::new();
        store.apply_entry(5, &Command::RegisterSession);
        let count = transaction(&[("n", Expected::Absent)], &[("n", Some("1"))]);
        assert_eq!(
            store.apply_entry(6, &in_session(5, 1, 1, count.clone())),
            ApplyOutcome::Applied(None)
        );
        // Its check does not hold any more, because it went through.
        assert_eq!(
            store.apply_entry(7, &in_session(5, 1, 1, count.clone())),
            ApplyOutcome::Duplicate
        );
        // The other way round: refused, and then its check would hold.
        assert_eq!(
            store.apply_entry(8, &in_session(5, 2, 1, count.clone())),
            ApplyOutcome::Conflict(0)
        );
        store.apply(&Command::Delete { key: "n".into() });
        assert_eq!(
            store.apply_entry(9, &in_session(5, 2, 1, count.clone())),
            ApplyOutcome::Conflict(0)
        );
        assert_eq!(text(&store, "n"), None);
        // As a new request it goes through, and the settled ones are forgotten.
        assert_eq!(
            store.apply_entry(10, &in_session(5, 3, 3, count)),
            ApplyOutcome::Applied(None)
        );
        let session = store.session(5).unwrap();
        assert!(session.refused.is_empty());
        assert_eq!(session.applied, BTreeSet::from([3]));
    }

    #[test]
    fn refused_transactions_count_toward_what_a_session_may_leave_unacknowledged() {
        let mut store = KvStore::new();
        store.apply_entry(1, &Command::RegisterSession);
        let refused = transaction(&[("n", Expected::Present)], &[("n", None)]);
        for seq in 1..=MAX_UNACKNOWLEDGED_PER_SESSION as u64 {
            assert_eq!(
                store.apply_entry(1 + seq, &in_session(1, seq, 1, refused.clone())),
                ApplyOutcome::Conflict(0)
            );
        }
        let next = MAX_UNACKNOWLEDGED_PER_SESSION as u64 + 1;
        assert_eq!(
            store.apply_entry(1 + next, &in_session(1, next, 1, refused)),
            ApplyOutcome::SessionFull
        );
    }

    /// The position of a command in the enum is its number on disk and on the wire.
    #[test]
    fn a_transaction_is_encoded_after_every_older_command() {
        let encoded = transaction(&[], &[("a", None)]).encode().unwrap();
        assert_eq!(encoded[..4], [8, 0, 0, 0]);
        assert_eq!(
            Command::decode(&encoded).unwrap(),
            transaction(&[], &[("a", None)])
        );
    }

    /// Writes `key` so that it expires at `at`.
    fn lease(key: &str, at: u64) -> Command {
        let Command::Transaction(transaction) = transaction(&[], &[(key, Some("v"))]) else {
            unreachable!()
        };
        Command::ExpiringTransaction {
            transaction,
            expires_at_ms: BTreeMap::from([(0, at)]),
        }
    }

    fn expire(now_ms: u64) -> Command {
        Command::ExpireKeys { now_ms }
    }

    #[test]
    fn a_key_goes_when_the_log_says_that_its_time_has_come() {
        let mut store = KvStore::new();
        store.apply(&lease("a", 5_000));
        store.apply(&lease("b", 6_000));
        store.apply(&put("c", "stays"));
        assert!(!store.has_expired(4_999) && store.has_expired(5_000));
        store.apply(&expire(4_999));
        assert_eq!(store.len(), 3);
        store.apply(&expire(5_000));
        assert_eq!((text(&store, "a"), store.len()), (None, 2));
        store.apply(&expire(u64::MAX));
        assert_eq!(text(&store, "c").as_deref(), Some("stays"));
        assert_eq!((store.len(), store.keys_expired()), (1, 2));
        assert!(!store.has_expired(u64::MAX));
    }

    /// While the store is frozen, and while it is not.
    #[test]
    fn the_last_write_decides_when_a_key_expires() {
        for frozen in [false, true] {
            let mut store = KvStore::new();
            for key in ["put", "sooner", "later", "same", "deleted", "again"] {
                store.apply(&lease(key, 5_000));
            }
            let state = frozen.then(|| store.freeze());
            store.apply(&put("put", "v"));
            store.apply(&lease("sooner", 2_000));
            store.apply(&lease("later", 9_000));
            store.apply(&lease("same", 5_000));
            store.apply(&Command::Delete {
                key: "deleted".into(),
            });
            store.apply(&Command::Delete {
                key: "again".into(),
            });
            store.apply(&put("again", "v"));
            assert_eq!(store.expiring_count(), 3, "sooner, later and same");
            store.apply(&expire(2_000));
            assert_eq!(text(&store, "sooner"), None);
            store.apply(&expire(5_000));
            assert_eq!(text(&store, "same"), None);
            drop(state);
            store.thaw();
            for key in ["put", "later", "again"] {
                assert!(store.get(key).is_some(), "{key}");
            }
            store.apply(&expire(9_000));
            assert_eq!((store.len(), store.expiring_count()), (2, 0));
        }
    }

    /// A deletion that comes with a time leaves nothing behind that could expire.
    #[test]
    fn a_deleted_key_does_not_expire() {
        let mut store = KvStore::new();
        store.apply(&lease("a", 5_000));
        let Command::Transaction(delete) = transaction(&[], &[("a", None)]) else {
            unreachable!()
        };
        store.apply(&Command::ExpiringTransaction {
            transaction: delete,
            expires_at_ms: BTreeMap::from([(0, 5_000)]),
        });
        assert_eq!((store.len(), store.expiring_count()), (0, 0));
    }

    #[test]
    fn one_entry_removes_a_limited_number_and_the_longest_expired_first() {
        let mut store = KvStore::new();
        for n in 0..=MAX_EXPIRED_PER_ENTRY {
            store.apply(&lease(&format!("k{n}"), 10_000 - n as u64));
        }
        store.apply(&expire(10_000));
        assert_eq!(store.len(), 1);
        assert!(store.get("k0").is_some(), "it expired last");
        store.apply(&expire(10_000));
        assert!(store.is_empty());
    }

    #[test]
    fn only_the_writes_named_expire_and_none_if_a_check_fails() {
        let mut store = KvStore::new();
        let Command::Transaction(transaction) = transaction(
            &[("a", Expected::Absent)],
            &[("a", Some("1")), ("b", Some("2"))],
        ) else {
            unreachable!()
        };
        let command = Command::ExpiringTransaction {
            transaction,
            expires_at_ms: BTreeMap::from([(1, 5_000)]),
        };
        store.apply_entry(1, &Command::RegisterSession);
        let in_session = |seq| in_session(1, seq, 1, command.clone());
        assert_eq!(
            store.apply_entry(2, &in_session(1)),
            ApplyOutcome::Applied(None)
        );
        assert_eq!(
            store.apply_entry(3, &in_session(2)),
            ApplyOutcome::Conflict(0)
        );
        assert_eq!(store.expiring_count(), 1);
        store.apply(&expire(5_000));
        assert_eq!(text(&store, "a").as_deref(), Some("1"));
        assert_eq!(text(&store, "b"), None);
        // A copy that comes after the key has expired does not bring it back.
        assert_eq!(
            store.apply_entry(5, &in_session(1)),
            ApplyOutcome::Duplicate
        );
        assert_eq!(text(&store, "b"), None);
    }

    #[test]
    fn the_commands_for_expiry_are_encoded_after_every_older_one() {
        for (number, command) in [(9, lease("a", 5)), (10, expire(5))] {
            let encoded = command.encode().unwrap();
            assert_eq!(encoded[..4], [number, 0, 0, 0]);
            assert_eq!(Command::decode(&encoded).unwrap(), command);
        }
    }
}
