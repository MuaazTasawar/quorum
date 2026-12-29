//! Linearizable reads answered by a follower (Raft dissertation §6.4): it asks the leader for
//! its commit index, which the leader gives once it has proven that it still leads, and answers
//! from its own state once it has applied that far. The leader is asked once for all the reads
//! waiting at that moment, and does no work per read.

use super::*;

/// A read waiting on this node, which is not the leader.
struct WaitingRead {
    read: Read,
    respond_to: oneshot::Sender<QueryResult>,
    arrived: Instant,
}

/// The question that is open: which reads it is for, and who was asked.
struct Asked {
    id: u64,
    leader: NodeId,
    reads: Vec<WaitingRead>,
}

/// The reads waiting on a follower, by how far they have got.
pub(super) struct FollowerReads {
    /// Not asked about yet. Reads that arrive while a question is open wait here for the next:
    /// the leader may have settled the open one before they arrived.
    queued: Vec<WaitingRead>,
    asked: Option<Asked>,
    /// Waiting for this node to apply everything up to an index.
    confirmed: Vec<(u64, WaitingRead)>,
    /// Numbers the questions. Starts anywhere, not at 0: an answer to a question asked before
    /// a restart may still be on its way, and must not pass for the answer to a new one.
    next_id: u64,
    /// Reads answered this way since the node started.
    pub(super) answered: u64,
}

impl FollowerReads {
    pub(super) fn new() -> Self {
        Self {
            queued: Vec::new(),
            asked: None,
            confirmed: Vec::new(),
            next_id: raft_core::clock::random_between(0, u64::MAX / 2),
            answered: 0,
        }
    }

    fn len(&self) -> usize {
        self.queued.len() + self.asked.as_ref().map_or(0, |a| a.reads.len()) + self.confirmed.len()
    }

    /// Sends every waiting read to the leader instead.
    pub(super) fn redirect_all(&mut self, leader_hint: Option<NodeId>) {
        let asked = self.asked.take().map(|a| a.reads).unwrap_or_default();
        let confirmed = self.confirmed.drain(..).map(|(_, read)| read);
        redirect(
            self.queued.drain(..).chain(asked).chain(confirmed),
            leader_hint,
        );
    }
}

fn redirect(reads: impl IntoIterator<Item = WaitingRead>, leader_hint: Option<NodeId>) {
    for read in reads {
        let _ = read.respond_to.send(QueryResult::NotLeader { leader_hint });
    }
}

/// Leader only: a follower's question that waits for proof that this node still leads.
pub(super) struct RemoteRead {
    id: u64,
    read_index: u64,
    pub(super) required_seq: u64,
}

impl Cluster {
    /// Takes reads that reached this node while it is not the leader. `drive_follower_reads`,
    /// at the end of the same pass, asks the leader about them.
    pub(super) fn queue_follower_reads(&mut self, queries: Vec<ClientQuery>) {
        let arrived = Instant::now();
        for query in queries {
            if self.follower_reads.len() >= self.max_pending() {
                let _ = query.respond_to.send(QueryResult::Overloaded);
                continue;
            }
            self.follower_reads.queued.push(WaitingRead {
                read: query.read,
                respond_to: query.respond_to,
                arrived,
            });
        }
    }

    /// Moves waiting reads on: answers those this node has applied enough for, sends those that
    /// have waited too long or whose leader is gone to the leader, and asks about new ones.
    /// Called at the end of every event-loop pass; heartbeats, or the election timer when there
    /// are none, see to it that those keep coming.
    pub(super) fn drive_follower_reads(&mut self) {
        if self.follower_reads.len() == 0 {
            return;
        }
        let leader = self.known_leader;

        // Whoever was asked no longer leads, as far as this node knows: no answer may come.
        if self
            .follower_reads
            .asked
            .as_ref()
            .is_some_and(|asked| Some(asked.leader) != leader)
        {
            let asked = self.follower_reads.asked.take();
            redirect(asked.into_iter().flat_map(|a| a.reads), leader);
        }

        let last_applied = self.volatile.last_applied;
        let mut waiting = Vec::new();
        for (read_index, read) in std::mem::take(&mut self.follower_reads.confirmed) {
            if last_applied >= read_index {
                let answer = match self.read_state(&read.read) {
                    QueryResult::Value(value) => QueryResult::FollowerValue(value),
                    QueryResult::Page { page, .. } => QueryResult::Page {
                        page,
                        from_follower: true,
                    },
                    other => other,
                };
                let _ = read.respond_to.send(answer);
                self.follower_reads.answered += 1;
            } else {
                waiting.push((read_index, read));
            }
        }
        self.follower_reads.confirmed = waiting;

        self.redirect_overdue_reads(leader);

        if self.follower_reads.asked.is_some() || self.follower_reads.queued.is_empty() {
            return;
        }
        let reads = std::mem::take(&mut self.follower_reads.queued);
        let id = self.follower_reads.next_id;
        self.follower_reads.next_id += 1;
        match leader.filter(|&id| id != self.config.id) {
            Some(leader)
                if self.send_to(leader, RpcMessage::ReadIndex(ReadIndexRequest { id })) =>
            {
                self.follower_reads.asked = Some(Asked { id, leader, reads });
            }
            _ => redirect(reads, leader),
        }
    }

    /// The question or its answer may have been lost, the leader may not reach a majority, or
    /// this node may be far behind: the leader is then the better place to ask. Also forgets
    /// reads whose caller has gone away.
    fn redirect_overdue_reads(&mut self, leader: Option<NodeId>) {
        let limit = self.election_timeout.min;
        let overdue = |read: &WaitingRead| read.arrived.elapsed() >= limit;
        let reads = &mut self.follower_reads;

        // Oldest first in each list. An unanswered question is given up as a whole, so that
        // the reads behind it can be asked about.
        if reads
            .asked
            .as_ref()
            .is_some_and(|asked| asked.reads.first().is_some_and(overdue))
        {
            let asked = reads.asked.take();
            redirect(asked.into_iter().flat_map(|a| a.reads), leader);
        }
        let (late, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut reads.queued)
            .into_iter()
            .filter(|read| !read.respond_to.is_closed())
            .partition(overdue);
        reads.queued = waiting;
        redirect(late, leader);
        let (late, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut reads.confirmed)
            .into_iter()
            .filter(|(_, read)| !read.respond_to.is_closed())
            .partition(|(_, read)| overdue(read));
        reads.confirmed = waiting;
        redirect(late.into_iter().map(|(_, read)| read), leader);
    }

    /// The leader's answer. It holds whatever has happened to terms and leaders since: the
    /// reads arrived before the question was asked, and everything committed by then is at or
    /// below this index.
    pub(super) fn handle_read_index_response(&mut self, resp: ReadIndexResponse) {
        let Some(asked) = self
            .follower_reads
            .asked
            .take_if(|asked| asked.id == resp.id)
        else {
            return; // an answer to a question that was given up
        };
        match resp.read_index {
            Some(index) => self
                .follower_reads
                .confirmed
                .extend(asked.reads.into_iter().map(|read| (index, read))),
            None => {
                let leader_hint = self.known_leader.filter(|&id| id != asked.leader);
                redirect(asked.reads, leader_hint);
            }
        }
    }

    /// A follower asks for this node's commit index. The same proof as for a read of its own:
    /// a majority must answer a heartbeat round that begins after the question arrived.
    pub(super) fn handle_read_index_request(&mut self, from: NodeId, req: ReadIndexRequest) {
        if self.volatile.role != Role::Leader {
            self.answer_read_index(from, req.id, None);
            return;
        }
        let read_index = self.read_index();
        // A follower has one question open at a time, so a newer one replaces the older.
        self.remote_reads.insert(
            from,
            RemoteRead {
                id: req.id,
                read_index,
                required_seq: self.heartbeat_seq + 1,
            },
        );
        self.start_read_round();
    }

    /// Leader only: answers the followers' questions for which leadership is now proven. That
    /// this node has applied that far does not matter, the follower will have to.
    pub(super) fn answer_proven_read_indexes(&mut self) {
        if self.remote_reads.is_empty() || self.volatile.role != Role::Leader {
            return;
        }
        let mut proven: Vec<(NodeId, u64, u64)> = self
            .remote_reads
            .iter()
            .filter(|(_, read)| {
                self.leader_state.has_quorum_acked(
                    read.required_seq,
                    self.config.id,
                    &self.membership,
                )
            })
            .map(|(&peer, read)| (peer, read.id, read.read_index))
            .collect();
        proven.sort_unstable();
        for (peer, id, read_index) in proven {
            self.remote_reads.remove(&peer);
            self.answer_read_index(peer, id, Some(read_index));
        }
    }

    /// This node no longer leads: tells the followers that are waiting for its answer.
    pub(super) fn refuse_read_indexes(&mut self) {
        let mut waiting: Vec<(NodeId, u64)> = self
            .remote_reads
            .drain()
            .map(|(peer, read)| (peer, read.id))
            .collect();
        waiting.sort_unstable();
        for (peer, id) in waiting {
            self.answer_read_index(peer, id, None);
        }
    }

    fn answer_read_index(&mut self, to: NodeId, id: u64, read_index: Option<u64>) {
        self.send_to(
            to,
            RpcMessage::ReadIndexResponse(ReadIndexResponse { id, read_index }),
        );
    }
}
