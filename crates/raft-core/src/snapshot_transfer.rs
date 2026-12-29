use crate::messages::InstallSnapshotRequest;
use crate::state::Role;
use crate::state::{LeaderState, NodeId, PersistentState, Term, VolatileState};
use std::sync::Arc;

/// Where a leader reads the snapshot it is sending: the snapshot file, read a chunk at a time,
/// so a transfer never holds the whole snapshot in memory. (Bytes in memory serve in tests.)
pub trait SnapshotSource: Send + Sync + std::fmt::Debug {
    /// The size of the snapshot in bytes.
    fn total_len(&self) -> u64;
    /// `len` bytes from `offset`, all of them inside the snapshot.
    fn read_at(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>>;
}

impl SnapshotSource for Vec<u8> {
    fn total_len(&self) -> u64 {
        self.len() as u64
    }

    fn read_at(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
        Ok(self[offset as usize..offset as usize + len].to_vec())
    }
}

/// The largest snapshot a node will agree to receive (256 GiB). It is stored in a file as it
/// arrives, so what this guards is the disk. Builds that could only hold the state in memory
/// accept 1 GiB at most.
pub const MAX_SNAPSHOT_BYTES: u64 = 256 << 30;

/// How many heartbeats in a row may pass with nothing confirmed before what was sent is taken for
/// lost. More than one, so that a link whose round trip is longer than a heartbeat can still keep
/// its window open.
const STALLED_AFTER_TICKS: u32 = 4;

/// The sending side of one snapshot transfer to one follower: which snapshot, how much of it
/// has been sent, and how much the follower has confirmed. Pure bookkeeping: it builds the next
/// chunk to send and moves its position from the follower's answers.
///
/// Chunks are streamed: up to a window of them may be on their way at once, so the transfer is
/// not held to one chunk per round trip. The window starts at one chunk, grows by one with every
/// answer that shows progress, and falls back to one when the follower stops making progress
/// (a lost chunk, a slow link), at which point sending resumes from what it last confirmed. The
/// receiver takes chunks strictly in order, so nothing more is needed to recover from a loss.
///
/// It holds its source (the snapshot file, open, shared by every follower being sent the same
/// snapshot) for the whole transfer, so a newer snapshot taken on the leader meanwhile cannot
/// change what is being sent half way through.
#[derive(Debug, Clone)]
pub struct SnapshotSender {
    last_included_index: u64,
    last_included_term: Term,
    data: Arc<dyn SnapshotSource>,
    /// Everything before this is confirmed by the follower.
    confirmed: u64,
    /// Everything before this has been sent.
    sent: u64,
    /// The final chunk is among what has been sent.
    done_sent: bool,
    /// How many chunks may be unconfirmed at once, and the most that may grow to.
    window: u64,
    max_window: u64,
    /// `tick`s since the follower last confirmed something.
    quiet_ticks: u32,
}

impl SnapshotSender {
    pub fn new(
        last_included_index: u64,
        last_included_term: Term,
        data: Arc<dyn SnapshotSource>,
        max_window: u64,
    ) -> Self {
        Self {
            last_included_index,
            last_included_term,
            data,
            confirmed: 0,
            sent: 0,
            done_sent: false,
            window: 1,
            max_window: max_window.max(1),
            quiet_ticks: 0,
        }
    }

    pub fn last_included_index(&self) -> u64 {
        self.last_included_index
    }

    /// How much the follower has confirmed.
    pub fn offset(&self) -> u64 {
        self.confirmed
    }

    pub fn total_len(&self) -> u64 {
        self.data.total_len()
    }

    /// The next chunk to send, at most `chunk_bytes` long, or `None` if the window is full or
    /// everything has been sent. Counts as sent; see [`not_sent`](Self::not_sent). If its bytes
    /// cannot be read, nothing changes and the error is returned.
    pub fn next_chunk(
        &mut self,
        chunk_bytes: usize,
        term: Term,
        leader_id: NodeId,
        seq: u64,
    ) -> std::io::Result<Option<InstallSnapshotRequest>> {
        let chunk_bytes = chunk_bytes.max(1) as u64;
        if self.done_sent || self.sent - self.confirmed >= self.window * chunk_bytes {
            return Ok(None);
        }
        let end = (self.sent + chunk_bytes).min(self.total_len());
        let mut request = self.probe(term, leader_id, seq);
        request.data = self.data.read_at(self.sent, (end - self.sent) as usize)?;
        request.done = end == self.total_len();
        self.done_sent = request.done;
        self.sent = end;
        Ok(Some(request))
    }

    /// Takes back a chunk that could not be handed to the network after all.
    pub fn not_sent(&mut self, chunk: &InstallSnapshotRequest) {
        self.sent = self.sent.min(chunk.offset);
        self.done_sent = false;
    }

    /// A chunk with no data, at the position after the last one sent. Stands in for a heartbeat
    /// while the window is full: the follower answers it like any chunk, with its position.
    pub fn probe(&self, term: Term, leader_id: NodeId, seq: u64) -> InstallSnapshotRequest {
        InstallSnapshotRequest {
            term,
            leader_id,
            last_included_index: self.last_included_index,
            last_included_term: self.last_included_term,
            offset: self.sent,
            total_len: self.total_len(),
            data: Vec::new(),
            done: false,
            seq,
        }
    }

    /// Takes the follower's reported position. Returns true if it differs from where
    /// the follower was, in either direction: forward means chunks were accepted and more
    /// should go out, backward means the follower lost what it had. Returns false
    /// for a repeated answer, which must not trigger another send (or every duplicate
    /// would multiply the traffic).
    pub fn acknowledge(&mut self, next_offset: u64) -> bool {
        let position = next_offset.min(self.total_len());
        if position == self.confirmed {
            return false;
        }
        if position > self.confirmed {
            self.confirmed = position;
            self.sent = self.sent.max(position);
            self.window = (self.window + 1).min(self.max_window);
        } else {
            self.confirmed = position;
            self.start_again_from_confirmed();
        }
        self.quiet_ticks = 0;
        true
    }

    /// Called at a steady pace (every heartbeat). If nothing has been confirmed for several
    /// calls, whatever was on its way is taken for lost and goes out again, one chunk at a time.
    pub fn tick(&mut self) {
        self.quiet_ticks += 1;
        if self.quiet_ticks >= STALLED_AFTER_TICKS {
            self.start_again_from_confirmed();
            self.quiet_ticks = 0;
        }
    }

    fn start_again_from_confirmed(&mut self) {
        self.sent = self.confirmed;
        self.done_sent = false;
        self.window = 1;
    }
}

/// What the receiving side made of one chunk.
#[derive(Debug, PartialEq, Eq)]
pub enum ChunkOutcome {
    /// Stored; the transfer continues. `next_offset` is where the next chunk must start.
    Accepted { next_offset: u64 },
    /// That was the last chunk: the whole snapshot is here.
    Complete,
    /// The chunk does not start where the next one should (lost, repeated or reordered).
    /// Nothing was stored; `expected` is where the sender must continue from.
    Misaligned { expected: u64 },
    /// The chunk contradicts the transfer (runs past the announced size, or the last
    /// chunk leaves the snapshot short). The transfer is abandoned and starts over.
    Invalid,
}

/// The receiving side of one snapshot transfer: takes chunks strictly in order. Pure
/// bookkeeping: whoever holds it stores each accepted chunk (in a file) where it says.
#[derive(Debug)]
pub struct SnapshotAssembler {
    last_included_index: u64,
    last_included_term: Term,
    total_len: u64,
    received: u64,
}

impl SnapshotAssembler {
    /// Starts receiving a snapshot, or `None` if its announced size is refused.
    pub fn start(
        last_included_index: u64,
        last_included_term: Term,
        total_len: u64,
    ) -> Option<Self> {
        Self::resume(last_included_index, last_included_term, total_len, 0)
    }

    /// Carries on receiving a snapshot of which the first `have` bytes are already stored, or
    /// `None` if its announced size is refused. More than the snapshot holds starts it over.
    pub fn resume(
        last_included_index: u64,
        last_included_term: Term,
        total_len: u64,
        have: u64,
    ) -> Option<Self> {
        if total_len > MAX_SNAPSHOT_BYTES {
            return None;
        }
        Some(Self {
            last_included_index,
            last_included_term,
            total_len,
            received: if have <= total_len { have } else { 0 },
        })
    }

    /// Forgets what was received: the transfer starts over.
    pub fn restart(&mut self) {
        self.received = 0;
    }

    /// True if this assembler is receiving the snapshot `request` belongs to.
    pub fn is_receiving(&self, request: &InstallSnapshotRequest) -> bool {
        self.last_included_index == request.last_included_index
            && self.last_included_term == request.last_included_term
            && self.total_len == request.total_len
    }

    pub fn received(&self) -> u64 {
        self.received
    }

    /// Takes the chunk of `len` bytes at `offset`. On `Accepted` and `Complete` the caller
    /// stores the chunk at `offset`; on anything else it stores nothing.
    pub fn accept(&mut self, offset: u64, len: usize, done: bool) -> ChunkOutcome {
        let have = self.received;
        if offset != have {
            return ChunkOutcome::Misaligned { expected: have };
        }
        let have = have + len as u64;
        if have > self.total_len || (done && have != self.total_len) {
            return ChunkOutcome::Invalid;
        }
        self.received = have;
        if done {
            return ChunkOutcome::Complete;
        }
        ChunkOutcome::Accepted { next_offset: have }
    }
}

/// How a node treats an InstallSnapshot request's term. Returns `None` if the sender
/// is a stale leader (its term is below ours: refuse, and the answer carries our term
/// so it steps down). Otherwise the sender is the legitimate leader: its term is
/// adopted, this node becomes (or stays) a follower, and `Some(is_new_term)` says
/// whether the term moved. Mirrors what `handle_append_entries` does first.
pub fn accept_leader_term(
    persistent: &mut PersistentState,
    volatile: &mut VolatileState,
    term: Term,
) -> Option<bool> {
    if term < persistent.current_term {
        return None;
    }
    let is_new_term = term > persistent.current_term;
    if is_new_term {
        persistent.current_term = term;
        persistent.voted_for = None;
    }
    volatile.role = Role::Follower;
    volatile.last_heartbeat = crate::clock::now();
    Some(is_new_term)
}

/// The leader's bookkeeping once a follower reports its state now includes everything
/// through `last_included_index`: that prefix matches, and replication resumes from
/// the entry after it. Monotonic, like every other update to `match_index`.
pub fn apply_snapshot_installed(
    leader_state: &mut LeaderState,
    follower_id: NodeId,
    last_included_index: u64,
) {
    let known_match = leader_state
        .match_index
        .get(&follower_id)
        .copied()
        .unwrap_or(0);
    let new_match = known_match.max(last_included_index);
    leader_state.match_index.insert(follower_id, new_match);
    leader_state.next_index.insert(follower_id, new_match + 1);
    // Whatever entries were sent before the follower needed a snapshot are not on it:
    // replication starts afresh after the snapshot.
    leader_state
        .flow
        .entry(follower_id)
        .or_default()
        .restart(new_match + 1);
}

#[cfg(test)]
mod tests {
    use super::*;

    impl SnapshotSender {
        /// `next_chunk` from bytes in memory, which cannot fail to be read.
        fn next_chunk_ok(
            &mut self,
            chunk_bytes: usize,
            term: Term,
            leader_id: NodeId,
            seq: u64,
        ) -> Option<InstallSnapshotRequest> {
            self.next_chunk(chunk_bytes, term, leader_id, seq).unwrap()
        }
    }

    fn bytes(n: usize) -> Arc<Vec<u8>> {
        Arc::new((0..n).map(|i| (i % 251) as u8).collect())
    }

    fn sender(n: usize, max_window: u64) -> SnapshotSender {
        SnapshotSender::new(1, 1, bytes(n), max_window)
    }

    /// The offsets of every chunk the sender will let go right now.
    fn burst(sender: &mut SnapshotSender, chunk: usize) -> Vec<u64> {
        std::iter::from_fn(|| sender.next_chunk_ok(chunk, 1, 1, 0))
            .map(|c| c.offset)
            .collect()
    }

    #[test]
    fn a_snapshot_is_cut_into_chunks_that_reassemble_exactly() {
        let data = bytes(1000);
        let mut sender = SnapshotSender::new(7, 2, data.clone(), 4);
        let mut assembler = SnapshotAssembler::start(7, 2, 1000).unwrap();
        let mut chunks = 0;
        let mut on_the_way = std::collections::VecDeque::new();
        let mut assembled = Vec::new();
        loop {
            on_the_way.extend(std::iter::from_fn(|| sender.next_chunk_ok(300, 3, 1, 9)));
            let chunk = on_the_way.pop_front().expect("the transfer is not stuck");
            assert!(chunk.data.len() <= 300);
            chunks += 1;
            match assembler.accept(chunk.offset, chunk.data.len(), chunk.done) {
                ChunkOutcome::Accepted { next_offset } => {
                    assembled.extend_from_slice(&chunk.data);
                    assert!(sender.acknowledge(next_offset));
                }
                ChunkOutcome::Complete => {
                    assembled.extend_from_slice(&chunk.data);
                    break;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(chunks, 4);
        assert_eq!(assembled, *data);
    }

    #[test]
    fn only_the_last_chunk_is_marked_done() {
        assert!(!sender(10, 1).next_chunk_ok(4, 1, 1, 0).unwrap().done);
        assert!(sender(10, 1).next_chunk_ok(10, 1, 1, 0).unwrap().done);
        assert!(sender(10, 1).next_chunk_ok(1000, 1, 1, 0).unwrap().done);
    }

    #[test]
    fn an_empty_snapshot_is_one_empty_final_chunk() {
        let mut sender = sender(0, 4);
        let chunk = sender.next_chunk_ok(64, 1, 1, 0).unwrap();
        assert!(chunk.done && chunk.data.is_empty() && chunk.offset == 0);
        assert!(sender.next_chunk_ok(64, 1, 1, 0).is_none(), "and only one");
        let mut assembler = SnapshotAssembler::start(1, 1, 0).unwrap();
        assert_eq!(assembler.accept(0, 0, true), ChunkOutcome::Complete);
    }

    #[test]
    fn the_window_opens_with_progress_up_to_its_limit() {
        let mut sender = sender(1000, 3);
        assert_eq!(burst(&mut sender, 10), vec![0], "one chunk to begin with");
        assert!(sender.acknowledge(10));
        assert_eq!(burst(&mut sender, 10), vec![10, 20]);
        assert!(sender.acknowledge(20));
        assert_eq!(burst(&mut sender, 10), vec![30, 40]);
        assert!(sender.acknowledge(30));
        assert_eq!(burst(&mut sender, 10), vec![50], "never more than three");
        assert!(burst(&mut sender, 10).is_empty());
    }

    #[test]
    fn a_transfer_that_stalls_goes_back_to_what_was_confirmed_one_chunk_at_a_time() {
        let mut sender = sender(1000, 8);
        burst(&mut sender, 10);
        sender.acknowledge(10);
        assert_eq!(burst(&mut sender, 10), vec![10, 20]);

        for _ in 1..STALLED_AFTER_TICKS {
            sender.tick();
            assert!(
                burst(&mut sender, 10).is_empty(),
                "a slow answer is not a lost chunk"
            );
        }
        sender.tick();
        assert_eq!(burst(&mut sender, 10), vec![10], "stalled: from 10 again");

        // The answer to the first copy of 20 may still arrive, ahead of what was sent again.
        assert!(sender.acknowledge(30));
        assert_eq!(burst(&mut sender, 10), vec![30, 40]);
    }

    #[test]
    fn a_probe_carries_no_data_and_moves_nothing() {
        let mut sender = sender(100, 4);
        sender.next_chunk_ok(30, 1, 1, 5).unwrap();
        let probe = sender.probe(1, 1, 6);
        assert_eq!((probe.offset, probe.data.len(), probe.done), (30, 0, false));
        assert_eq!((probe.total_len, probe.seq), (100, 6));

        // A follower that took the chunk before it confirms the same position again.
        let mut assembler = SnapshotAssembler::start(1, 1, 100).unwrap();
        assembler.accept(0, 30, false);
        assert_eq!(
            assembler.accept(probe.offset, probe.data.len(), probe.done),
            ChunkOutcome::Accepted { next_offset: 30 }
        );
        sender.acknowledge(30);
        assert_eq!(burst(&mut sender, 30), vec![30, 60]);
    }

    #[test]
    fn a_chunk_that_could_not_be_queued_is_sent_again() {
        let mut sender = sender(20, 4);
        let chunk = sender.next_chunk_ok(20, 1, 1, 0).unwrap();
        assert!(chunk.done);
        sender.not_sent(&chunk);
        assert_eq!(burst(&mut sender, 20), vec![0]);
    }

    #[test]
    fn a_repeated_acknowledgement_does_not_ask_for_another_send() {
        let mut sender = sender(100, 4);
        assert!(sender.acknowledge(30));
        assert!(
            !sender.acknowledge(30),
            "a duplicate answer must not multiply the traffic"
        );
        assert!(
            sender.acknowledge(0),
            "a follower that lost its progress sends us back"
        );
        assert_eq!(sender.offset(), 0);
        assert_eq!(burst(&mut sender, 10), vec![0]);
    }

    #[test]
    fn an_acknowledgement_past_the_end_is_clamped() {
        let mut sender = sender(10, 1);
        sender.acknowledge(500);
        assert_eq!(sender.offset(), 10);
        // Nothing is left but to ask whether it is installed yet.
        let last = sender.next_chunk_ok(4, 1, 1, 0).unwrap();
        assert!(last.done && last.data.is_empty() && last.offset == 10);
    }

    #[test]
    fn a_repeated_chunk_is_not_stored_twice() {
        let mut assembler = SnapshotAssembler::start(1, 1, 100).unwrap();
        assert_eq!(
            assembler.accept(0, 30, false),
            ChunkOutcome::Accepted { next_offset: 30 }
        );
        assert_eq!(
            assembler.accept(0, 30, false),
            ChunkOutcome::Misaligned { expected: 30 }
        );
        assert_eq!(assembler.received(), 30);
    }

    #[test]
    fn a_chunk_that_skips_ahead_is_refused_and_says_where_to_continue() {
        let mut assembler = SnapshotAssembler::start(1, 1, 100).unwrap();
        assembler.accept(0, 30, false);
        assert_eq!(
            assembler.accept(60, 10, false),
            ChunkOutcome::Misaligned { expected: 30 }
        );
    }

    #[test]
    fn data_running_past_the_announced_size_invalidates_the_transfer() {
        let mut assembler = SnapshotAssembler::start(1, 1, 50).unwrap();
        assert_eq!(assembler.accept(0, 60, false), ChunkOutcome::Invalid);
    }

    #[test]
    fn a_final_chunk_that_leaves_the_snapshot_short_is_invalid() {
        let mut assembler = SnapshotAssembler::start(1, 1, 50).unwrap();
        assert_eq!(assembler.accept(0, 40, true), ChunkOutcome::Invalid);
    }

    #[test]
    fn a_transfer_resumes_from_what_is_stored_and_never_past_the_end() {
        let mut assembler = SnapshotAssembler::resume(7, 2, 100, 40).unwrap();
        assert_eq!(assembler.received(), 40);
        assert_eq!(
            assembler.accept(0, 30, false),
            ChunkOutcome::Misaligned { expected: 40 }
        );
        assert_eq!(assembler.accept(40, 60, true), ChunkOutcome::Complete);
        // More stored than the snapshot holds cannot be part of it.
        assert_eq!(
            SnapshotAssembler::resume(7, 2, 100, 101)
                .unwrap()
                .received(),
            0
        );
        assert!(SnapshotAssembler::resume(7, 2, MAX_SNAPSHOT_BYTES + 1, 0).is_none());
    }

    #[test]
    fn a_restarted_transfer_takes_the_first_chunk_again() {
        let mut assembler = SnapshotAssembler::start(7, 2, 100).unwrap();
        assembler.accept(0, 30, false);
        assembler.restart();
        assert_eq!(
            assembler.accept(0, 30, false),
            ChunkOutcome::Accepted { next_offset: 30 }
        );
    }

    #[test]
    fn a_chunk_that_cannot_be_read_changes_nothing() {
        #[derive(Debug)]
        struct Unreadable;
        impl SnapshotSource for Unreadable {
            fn total_len(&self) -> u64 {
                100
            }
            fn read_at(&self, _: u64, _: usize) -> std::io::Result<Vec<u8>> {
                Err(std::io::Error::other("disk gone"))
            }
        }
        let mut sender = SnapshotSender::new(1, 1, Arc::new(Unreadable), 4);
        assert!(sender.next_chunk(30, 1, 1, 0).is_err());
        assert_eq!(sender.probe(1, 1, 0).offset, 0, "nothing counts as sent");
    }

    #[test]
    fn a_snapshot_larger_than_the_limit_is_refused_up_front() {
        assert!(SnapshotAssembler::start(1, 1, MAX_SNAPSHOT_BYTES + 1).is_none());
        assert!(SnapshotAssembler::start(1, 1, MAX_SNAPSHOT_BYTES).is_some());
    }

    #[test]
    fn a_chunk_is_recognised_as_belonging_to_the_transfer_in_progress() {
        let assembler = SnapshotAssembler::start(7, 2, 100).unwrap();
        let same = SnapshotSender::new(7, 2, bytes(100), 1)
            .next_chunk_ok(10, 1, 1, 0)
            .unwrap();
        let other_index = SnapshotSender::new(8, 2, bytes(100), 1)
            .next_chunk_ok(10, 1, 1, 0)
            .unwrap();
        let other_len = SnapshotSender::new(7, 2, bytes(101), 1)
            .next_chunk_ok(10, 1, 1, 0)
            .unwrap();
        assert!(assembler.is_receiving(&same));
        assert!(!assembler.is_receiving(&other_index));
        assert!(!assembler.is_receiving(&other_len));
    }

    #[test]
    fn a_stale_leaders_snapshot_is_refused_and_changes_nothing() {
        let mut persistent = PersistentState {
            current_term: 5,
            voted_for: Some(3),
        };
        let mut volatile = VolatileState::new();
        assert_eq!(accept_leader_term(&mut persistent, &mut volatile, 4), None);
        assert_eq!(
            (persistent.current_term, persistent.voted_for),
            (5, Some(3))
        );
    }

    #[test]
    fn a_newer_leaders_snapshot_moves_the_term_and_clears_the_vote() {
        let mut persistent = PersistentState {
            current_term: 5,
            voted_for: Some(3),
        };
        let mut volatile = VolatileState::new();
        volatile.role = Role::Candidate;
        assert_eq!(
            accept_leader_term(&mut persistent, &mut volatile, 6),
            Some(true)
        );
        assert_eq!((persistent.current_term, persistent.voted_for), (6, None));
        assert_eq!(volatile.role, Role::Follower);
        assert_eq!(
            accept_leader_term(&mut persistent, &mut volatile, 6),
            Some(false)
        );
    }

    #[test]
    fn an_installed_snapshot_moves_the_followers_progress_forward_only() {
        let mut state = LeaderState::default();
        state.match_index.insert(2, 3);
        state.next_index.insert(2, 1);
        state.flow.entry(2).or_default().sent(60);
        apply_snapshot_installed(&mut state, 2, 40);
        assert_eq!((state.match_index[&2], state.next_index[&2]), (40, 41));
        assert_eq!(
            state.flow[&2].first_to_send(41),
            41,
            "nothing counts as on its way"
        );
        assert_eq!(state.flow[&2].in_flight(), 0);
        apply_snapshot_installed(&mut state, 2, 10);
        assert_eq!(
            (state.match_index[&2], state.next_index[&2]),
            (40, 41),
            "never backwards"
        );
    }
}
