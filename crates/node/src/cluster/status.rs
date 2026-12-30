//! The `ClusterSnapshot` published to `/health`, `/metrics` and `/ws`.

use super::*;

impl Cluster {
    pub(super) fn publish_snapshot(&self) {
        let _ = self.snapshot_tx.send(ClusterSnapshot {
            node_id: self.config.id,
            role: format!("{:?}", self.volatile.role),
            current_term: self.persistent.current_term,
            commit_index: self.volatile.commit_index,
            last_applied: self.volatile.last_applied,
            log_len: self.log.last_index(),
            leader_hint: self.known_leader,
            wal_syncs: self.persistence.wal_sync_count(),
            dropped_messages: self.dropped_messages,
            members: self.membership.ids().collect(),
            learners: self.learners.keys().copied().collect(),
            snapshot_index: self.persistence.snapshot_base(),
            log_base: self.log.base_index(),
            snapshots_taken: self.snapshots_taken,
            snapshots_installed: self.snapshots_installed,
            elections_started: self.elections_started,
            leader_elections_won: self.leader_elections_won,
            leadership_lost: self.leadership_lost,
            wal_append: self.wal_append.clone(),
            snapshot_write: self.snapshot_write.clone(),
            peers: self.peer_snapshots(),
            client_sessions: self.kv_store.session_count() as u64,
            client_sessions_expired: self.kv_store.sessions_expired(),
            keys: self.kv_store.len() as u64,
            keys_expiring: self.kv_store.expiring_count() as u64,
            keys_expired: self.kv_store.keys_expired(),
            follower_reads: self.follower_reads.answered,
            data_on_disk: self.kv_store.is_on_disk(),
            data_file_bytes: self.data_file_bytes,
            unsaved_bytes: self.kv_store.unsaved_bytes() as u64,
            release: env!("CARGO_PKG_VERSION"),
            cluster_version: self.kv_store.cluster_version(),
            supported_cluster_version: storage::CLUSTER_VERSION,
        });
    }

    /// Replication progress of every other node, if this node is the leader.
    pub(super) fn peer_snapshots(&self) -> Vec<PeerSnapshot> {
        if self.volatile.role != Role::Leader {
            return Vec::new();
        }
        let now = raft_core::clock::now();
        let mut ids: Vec<NodeId> = self
            .membership
            .ids()
            .chain(self.learners.keys().copied())
            .filter(|&id| id != self.config.id)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids.into_iter()
            .map(|id| PeerSnapshot {
                id,
                match_index: self.leader_state.match_index.get(&id).copied().unwrap_or(0),
                next_index: self.leader_state.next_index.get(&id).copied().unwrap_or(0),
                millis_since_ack: self
                    .leader_state
                    .last_ack
                    .get(&id)
                    .map(|at| now.saturating_duration_since(*at).as_millis() as u64),
                snapshot_transfer: self.snapshot_sends.contains_key(&id),
                log_given_up: self.has_given_up_on(id),
                outrun_total: self.outrun_total.get(&id).copied().unwrap_or(0),
                learner: self.learners.contains_key(&id),
                allows_cluster_version: self
                    .announced
                    .get(&id)
                    .map(|announced| announced.supports.min(announced.allows)),
            })
            .collect()
    }
}
