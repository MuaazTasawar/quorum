//! Upgrading a cluster one node at a time: finding out what every node supports, and raising the
//! cluster version once all of them support more (see `storage::CLUSTER_VERSION`).
//!
//! A node says what it supports whenever it connects to another, so every node knows it of every
//! other, whoever leads. The version is raised by an entry in the log. From when that is applied,
//! older builds cannot be members any more: one that is started again as such stops with a message
//! that says so, and one that is to be added is refused. Until then, any node can go back to the
//! build it had. An operator who wants to keep that possible for longer sets
//! `QUORUM_MAX_CLUSTER_VERSION`; one node with it is enough.

use super::*;
use storage::CLUSTER_VERSION;

/// What a node said when it last connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Announced {
    /// The newest cluster version its build supports.
    pub(super) supports: u32,
    /// The highest it agrees to.
    pub(super) allows: u32,
}

impl Cluster {
    pub(super) fn node_announced(&mut self, id: NodeId, announced: Announced) {
        if self.announced.insert(id, announced) != Some(announced) {
            let Announced { supports, allows } = announced;
            info!(
                id,
                supports, allows, "a node said which cluster versions it knows"
            );
        }
    }

    /// The newest cluster version that this node's build supports and every other member (and
    /// learner) both supports and allows. `None` while one of them is silent, or has not said:
    /// it may come back with another build than it had.
    fn version_for_all(&self) -> Option<u32> {
        let mut version = self.config.max_cluster_version.min(CLUSTER_VERSION);
        for id in self.membership.ids().chain(self.learners.keys().copied()) {
            if id == self.config.id {
                continue;
            }
            // `last_ack` alone will not do: a new leader starts as if it had just heard from all.
            let answers = self.leader_state.ack_seq.contains_key(&id) && !self.is_silent(id);
            let announced = self.announced.get(&id).filter(|_| answers)?;
            version = version.min(announced.supports).min(announced.allows);
        }
        Some(version)
    }

    /// Leader only, every heartbeat interval: logs a higher cluster version if every node is
    /// ready for one. Returns whether it did; the entry has yet to be sent.
    pub(super) fn log_higher_version(&mut self) -> bool {
        // As for expired keys: not before this leader knows the latest state, and not while the
        // log is being handed over.
        let settled = self.volatile.role == Role::Leader
            && self.handover.is_none()
            && self.volatile.last_applied >= self.noop_index;
        let waiting = self.raising.is_some_and(|i| i > self.volatile.last_applied);
        if !settled || waiting {
            return false;
        }
        let Some(version) = self.version_for_all() else {
            return false;
        };
        if version <= self.kv_store.cluster_version() {
            return false;
        }
        info!(
            version,
            "every node supports a higher cluster version: raising it"
        );
        let command = Command::RaiseVersion { version }
            .encode()
            .expect("RaiseVersion always encodes");
        let index = self.log.append(self.persistent.current_term, command);
        self.append_to_wal(index);
        self.raising = Some(index);
        true
    }

    /// Whether a node said that its build does not support what this cluster uses already. It
    /// could read neither the snapshot nor the log.
    pub(super) fn is_too_old(&self, id: NodeId) -> bool {
        let version = self.kv_store.cluster_version();
        self.announced
            .get(&id)
            .is_some_and(|announced| announced.supports < version)
    }
}

/// A committed entry says that the cluster has moved on to a version this build does not
/// support. Whatever follows may be something it would misread.
pub(super) fn halt_if_unsupported(command: &Command, index: u64) {
    if let Command::RaiseVersion { version } = command {
        if *version > CLUSTER_VERSION {
            error!(
                index,
                version,
                supported = CLUSTER_VERSION,
                "the cluster has moved on to a version this build does not support - halting \
                 node. Start it with a newer version"
            );
            panic!("fatal: cluster version {version} is not supported by this build");
        }
    }
}
