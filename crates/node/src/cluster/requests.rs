//! Client writes and reads: group-committed write batches, backpressure, and linearizable
//! (ReadIndex) or local reads.

use super::*;
use storage::Reading;

impl Cluster {
    /// Most unfinished writes (and, separately, most waiting reads) this node will
    /// hold at once. Past this the node says so immediately instead of queueing
    /// more: if the majority is unreachable, an ever-growing pile of requests
    /// that can never complete helps no one.
    pub(super) fn max_pending(&self) -> usize {
        self.config.limits.channel_capacity
    }

    /// One-at-a-time form of `handle_client_commands`, for tests.
    #[cfg(test)]
    pub(super) fn handle_client_command(&mut self, cmd: ClientCommand) {
        self.handle_client_commands(vec![cmd]);
    }

    /// Handles a batch of client writes as one unit: every accepted command is
    /// appended to the log, the whole batch is made durable with a SINGLE fsync,
    /// and one round of replication carries all of it. Nothing is acknowledged
    /// until the entries are durable and committed, exactly as before; batching
    /// only lets requests that arrived together share the cost of the disk sync.
    pub(super) fn handle_client_commands(&mut self, commands: Vec<ClientCommand>) {
        // A leader that is handing over takes no new writes: the follower taking over has to
        // catch up with a log that has stopped growing. Nothing is logged, so the writes are
        // simply sent on to it.
        if let Some(handover) = &self.handover {
            for cmd in commands {
                let _ = cmd.respond_to.send(ClientCommandResult::NotLeader {
                    leader_hint: Some(handover.target),
                });
            }
            return;
        }
        if self.volatile.role != Role::Leader {
            for cmd in commands {
                let _ = cmd.respond_to.send(ClientCommandResult::NotLeader {
                    leader_hint: self.known_leader,
                });
            }
            return;
        }

        let mut first_new_index: Option<u64> = None;
        for cmd in commands {
            if self.pending_commands.len() >= self.max_pending() {
                let _ = cmd.respond_to.send(ClientCommandResult::Overloaded);
                continue;
            }
            let encoded = match cmd.command.encode() {
                Ok(bytes) => bytes,
                Err(e) => {
                    warn!(error = %e, "failed to encode client command");
                    continue;
                }
            };
            let index = self.log.append(self.persistent.current_term, encoded);
            first_new_index.get_or_insert(index);
            self.pending_commands.insert(index, cmd.respond_to);
        }
        let Some(first) = first_new_index else { return };

        // Durable BEFORE anything is replicated or counted toward a majority.
        let new_entries = self.log.entries_after(first - 1);
        let started = Instant::now();
        persist_must(self.persistence.append_batch(&new_entries), "log append");
        self.wal_append.observe(started.elapsed());

        self.broadcast_append_entries();

        // A single-node cluster (or a leader whose own append already satisfies
        // a majority) never receives an AppendEntriesResponse to trigger this -
        // the commit check must also run right after the leader's own append.
        self.advance_leader_commit();
    }

    /// One-at-a-time form of `handle_client_queries`, for tests.
    #[cfg(test)]
    pub(super) fn handle_client_query(&mut self, query: ClientQuery) {
        self.handle_client_queries(vec![query]);
    }

    /// Answers a read from this node's state as it is now. If the disk has to be read for it, that
    /// is done by another thread, and the answer is still what the state is now.
    pub(super) fn answer_read(
        &self,
        read: &Read,
        respond_to: oneshot::Sender<QueryResult>,
        from_follower: bool,
    ) {
        let reading = match read {
            Read::Key(key) => self.kv_store.begin_get(key).map(move |value| {
                if from_follower {
                    QueryResult::FollowerValue(value)
                } else {
                    QueryResult::Value(value)
                }
            }),
            Read::Keys(listing) => {
                let page = self.kv_store.begin_list(listing);
                page.map(move |page| QueryResult::Page {
                    page,
                    from_follower,
                })
            }
        };
        let read = match reading {
            Reading::Done(answer) => {
                let _ = respond_to.send(answer);
                return;
            }
            Reading::OnDisk(read) => read,
        };
        if Arc::strong_count(&self.disk_reads) > self.max_pending() {
            let _ = respond_to.send(QueryResult::Overloaded);
            return;
        }
        if self.jobs.is_simulated() {
            // Another thread would make a run depend on more than its seed.
            let answer = persist_must(read(), "reading the data on disk");
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                let _ = respond_to.send(answer);
            });
            return;
        }
        let (slot, reporter) = (self.disk_reads.clone(), self.jobs.reporter());
        let work = move || {
            match jobs::guarded(read) {
                Ok(answer) => {
                    let _ = respond_to.send(answer);
                }
                Err(error) => reporter.report(jobs::JobResult::ReadFailed(error)),
            }
            drop(slot);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(work);
            }
            Err(_) => work(), // a test without a runtime
        }
    }

    /// The index a read arriving now must see. Never below this leader's own no-op: until that
    /// entry commits, our commit index may lag what earlier leaders committed, and only the
    /// no-op committing settles that.
    pub(super) fn read_index(&self) -> u64 {
        self.volatile.commit_index.max(self.noop_index)
    }

    /// Handles a batch of reads. Followers redirect, same as writes, unless they are to answer
    /// reads too (`ReadMode::AnyNode`, see `follower_reads`).
    ///
    /// In `Linearizable` mode the reads are parked until `complete_ready_reads` can
    /// prove two things: that a majority still recognised this node as leader
    /// after they arrived, and that this node has applied everything that was
    /// committed when they arrived. All reads waiting when a heartbeat
    /// round begins share it, which is sound because they arrived before it did. In
    /// `Local` mode each is answered at once from local state.
    pub(super) fn handle_client_queries(&mut self, queries: Vec<ClientQuery>) {
        if self.volatile.role != Role::Leader {
            if self.config.read_mode == ReadMode::AnyNode && self.known_leader.is_some() {
                self.queue_follower_reads(queries);
                return;
            }
            for query in queries {
                let _ = query.respond_to.send(QueryResult::NotLeader {
                    leader_hint: self.known_leader,
                });
            }
            return;
        }

        if self.config.read_mode == ReadMode::Local {
            for query in queries {
                self.answer_read(&query.read, query.respond_to, false);
            }
            return;
        }

        let read_index = self.read_index();

        let mut accepted = Vec::new();
        for query in queries {
            if self.pending_reads.len() + accepted.len() >= self.max_pending() {
                let _ = query.respond_to.send(QueryResult::Overloaded);
            } else {
                accepted.push(query);
            }
        }
        if accepted.is_empty() {
            return;
        }

        // A majority answering the NEXT round (or any later one) proves we were still
        // the leader at a moment no earlier than the arrival of these reads. A round
        // that has already begun would prove nothing: it could have been answered
        // before a newer leader existed.
        let required_seq = self.heartbeat_seq + 1;

        for query in accepted {
            self.pending_reads.push(PendingRead {
                read: query.read,
                respond_to: query.respond_to,
                read_index,
                required_seq,
            });
        }
        self.start_read_round();
    }

    /// Moves every waiting read on as far as it can go. Called at the end of every event-loop
    /// pass, after committed entries are applied.
    pub(super) fn drive_reads(&mut self) {
        self.start_read_round();
        self.complete_ready_reads();
        self.answer_proven_read_indexes();
        self.drive_follower_reads();
    }

    /// Begins the heartbeat round that waiting reads need, their own and followers', unless the
    /// newest round is still unproven. They then wait for that one to be settled, and every
    /// read that has arrived by then shares the next: under load, one round per round trip
    /// instead of one per batch of reads.
    ///
    /// Nothing waits for long. A round begun for any other reason, a write or the heartbeat
    /// timer, serves them just as well, so even if the newest round is lost altogether they
    /// have theirs within a heartbeat interval.
    pub(super) fn start_read_round(&mut self) {
        if self.volatile.role != Role::Leader {
            return;
        }
        let newest = self.heartbeat_seq;
        let one_is_needed = self
            .pending_reads
            .last()
            .is_some_and(|r| r.required_seq > newest)
            || self.remote_reads.values().any(|r| r.required_seq > newest)
            || self.backups.required_seq().is_some_and(|seq| seq > newest);
        if one_is_needed
            && self
                .leader_state
                .has_quorum_acked(newest, self.config.id, &self.membership)
        {
            self.broadcast_append_entries();
        }
    }

    /// Answers every waiting read that is now safe to answer. A read is safe once
    /// (1) a majority has answered a heartbeat round that began after it arrived,
    /// so leadership is proven, and (2) the state machine has applied up to the
    /// read's index, so the value it reads includes everything committed before
    /// the read began.
    pub(super) fn complete_ready_reads(&mut self) {
        if self.pending_reads.is_empty() || self.volatile.role != Role::Leader {
            return;
        }
        let last_applied = self.volatile.last_applied;

        let mut still_waiting = Vec::new();
        for read in std::mem::take(&mut self.pending_reads) {
            let leadership_proven = self.leader_state.has_quorum_acked(
                read.required_seq,
                self.config.id,
                &self.membership,
            );
            if leadership_proven && last_applied >= read.read_index {
                self.answer_read(&read.read, read.respond_to, false);
            } else {
                still_waiting.push(read);
            }
        }
        self.pending_reads = still_waiting;
    }
}
