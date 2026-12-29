//! Removing keys that have expired.
//!
//! When a key expires is decided by the leader's clock, but it is removed by an entry in the log
//! (`Command::ExpireKeys`), at the same place on every node. So the nodes never differ about
//! which keys exist, a read answered by a follower included, whatever their clocks say.

use super::*;

/// The newest entry that removes expired keys, while there may be more to remove after it.
pub(super) struct Expiring {
    index: u64,
    now_ms: u64,
}

impl Cluster {
    /// Leader only, every heartbeat interval: logs that time has passed if a key expired by now.
    /// Nothing is logged while none has. Returns whether something was; it has yet to be sent.
    pub(super) fn log_expired_keys(&mut self) -> bool {
        // Before its own no-op is applied this node may not know of the latest writes yet, and a
        // log that is being handed over must not grow.
        let settled = self.volatile.role == Role::Leader
            && self.handover.is_none()
            && self.volatile.last_applied >= self.noop_index;
        let waiting = self
            .expiring
            .as_ref()
            .is_some_and(|e| e.index > self.volatile.last_applied);
        let now_ms = raft_core::clock::wall_ms();
        let expired = self
            .kv_store
            .next_expiry_ms()
            .is_some_and(|at| at <= now_ms);
        if !settled || waiting || !expired {
            return false;
        }
        let command = Command::ExpireKeys { now_ms }
            .encode()
            .expect("ExpireKeys always encodes");
        let index = self.log.append(self.persistent.current_term, command);
        self.append_to_wal(index);
        self.expiring = Some(Expiring { index, now_ms });
        true
    }

    /// One entry removes a limited number of keys. If that was not all of them, goes on as soon
    /// as it is applied instead of at the next heartbeat. Called after entries are applied.
    pub(super) fn continue_expiring(&mut self) {
        let Some(last) = &self.expiring else {
            return;
        };
        if last.index > self.volatile.last_applied {
            return;
        }
        let now_ms = last.now_ms;
        self.expiring = None;
        let left = self
            .kv_store
            .next_expiry_ms()
            .is_some_and(|at| at <= now_ms);
        if left && self.log_expired_keys() {
            self.broadcast_append_entries();
            self.advance_leader_commit();
        }
    }
}
