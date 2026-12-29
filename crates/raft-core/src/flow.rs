//! How much the leader lets travel to one follower before that follower confirms it.
//!
//! Without a limit, every heartbeat and every new write sends a follower everything it has not
//! confirmed yet. A follower that is slow, or far behind, then gets the same entries many times
//! over, and the copies pile up in its queue on the leader: gigabytes, with large values. So the
//! leader sends entries once, in messages of bounded size, keeps at most a few of them
//! unconfirmed per follower, and sends the next as soon as one is confirmed.
//!
//! Nothing here needs retransmission timers. A message that was lost leaves a gap, and the next
//! message after it (or the next heartbeat) does not fit the follower's log: the follower refuses
//! it, saying where its log ends, and sending starts again from there. That is ordinary Raft log
//! matching; this only decides where each message starts.
//!
//! It starts again at once only the first time. A follower may go on refusing the same place:
//! because more messages of the same lot are still arriving, because it takes no entries while its
//! disk cannot keep up, or because it came back without its log. Answering every refusal with
//! another large message would keep both busy with nothing, and fill the queue to the follower. So
//! from the second refusal of a place on, the follower is only asked where it is, once per
//! heartbeat, until it accepts that.

use std::collections::VecDeque;

/// The most messages carrying entries that may be unconfirmed by one follower at once.
pub const MAX_APPENDS_IN_FLIGHT: usize = 4;

/// What has been sent to one follower and not confirmed yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicationFlow {
    /// Every entry up to here has been sent (or is known to be on the follower).
    sent_through: u64,
    /// The last entry of each message that is still unconfirmed, oldest first.
    in_flight: VecDeque<u64>,
    /// Where sending last started again after a refusal, until the follower gets further.
    restarted_at: Option<u64>,
    /// It refused that place again: no entries until it accepts a message.
    stalled: bool,
}

impl ReplicationFlow {
    /// The first entry the next message should carry, given the follower's `next_index`.
    pub fn first_to_send(&self, next_index: u64) -> u64 {
        next_index.max(self.sent_through + 1)
    }

    /// Whether another message with entries may go out now. If not, the follower is sent a
    /// message without entries, which still carries the commit index and asks where it is.
    pub fn has_room(&self) -> bool {
        !self.stalled && self.in_flight.len() < MAX_APPENDS_IN_FLIGHT
    }

    /// Records a message that carried entries through `last_index`.
    pub fn sent(&mut self, last_index: u64) {
        if last_index > self.sent_through {
            self.sent_through = last_index;
            self.in_flight.push_back(last_index);
        }
    }

    /// The follower holds everything through `match_index`.
    pub fn confirmed(&mut self, match_index: u64) {
        self.stalled = false;
        if self.restarted_at.is_some_and(|at| match_index >= at) {
            self.restarted_at = None;
        }
        while self
            .in_flight
            .front()
            .is_some_and(|&last| last <= match_index)
        {
            self.in_flight.pop_front();
        }
        self.sent_through = self.sent_through.max(match_index);
    }

    /// The follower refused a message: whatever is on its way is taken for lost, and sending
    /// starts again from `next_index`. The second time it is the same place, not at once.
    pub fn refused(&mut self, next_index: u64) {
        let again = self.restarted_at == Some(next_index);
        self.restart(next_index);
        self.restarted_at = Some(next_index);
        self.stalled = again;
    }

    /// Forgets what was sent: the next message starts at `next_index`.
    pub fn restart(&mut self, next_index: u64) {
        *self = Self {
            sent_through: next_index.saturating_sub(1),
            ..Self::default()
        };
    }

    /// How many messages with entries are unconfirmed.
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_sent_once_and_the_next_message_carries_on_from_the_last() {
        let mut flow = ReplicationFlow::default();
        assert_eq!(flow.first_to_send(1), 1);
        flow.sent(10);
        assert_eq!(flow.first_to_send(1), 11, "not 1 again");
        flow.sent(20);
        assert_eq!((flow.first_to_send(1), flow.in_flight()), (21, 2));
    }

    #[test]
    fn at_most_a_few_messages_are_unconfirmed() {
        let mut flow = ReplicationFlow::default();
        for i in 1..=MAX_APPENDS_IN_FLIGHT as u64 {
            assert!(flow.has_room());
            flow.sent(i * 10);
        }
        assert!(!flow.has_room());
        flow.confirmed(10);
        assert!(flow.has_room(), "one confirmed, one more may go");
        flow.confirmed(15);
        assert_eq!(
            flow.in_flight(),
            MAX_APPENDS_IN_FLIGHT - 1,
            "partly is not enough"
        );
        flow.confirmed(1000);
        assert_eq!(flow.in_flight(), 0);
        assert_eq!(flow.first_to_send(1), 1001);
    }

    #[test]
    fn a_refusal_starts_again_where_the_follower_is() {
        let mut flow = ReplicationFlow::default();
        flow.sent(10);
        flow.sent(20);
        flow.refused(6);
        assert_eq!((flow.first_to_send(6), flow.in_flight()), (6, 0));
        assert!(flow.has_room());
        // A late confirmation of the first message still counts.
        flow.confirmed(10);
        assert_eq!(flow.first_to_send(11), 11);
    }

    #[test]
    fn a_follower_that_keeps_refusing_the_same_place_is_not_sent_the_entries_every_time() {
        let mut flow = ReplicationFlow::default();
        flow.refused(6);
        assert!(flow.has_room(), "the first time at once");
        flow.sent(10);
        for _ in 0..3 {
            flow.refused(6);
            assert!(!flow.has_room());
            assert_eq!(flow.first_to_send(6), 6, "it is asked about that place");
        }
        flow.confirmed(5);
        assert!(flow.has_room(), "it accepts messages again");
        flow.sent(10);
        flow.refused(6);
        assert!(!flow.has_room(), "but it got no further");
        flow.refused(3);
        assert!(flow.has_room(), "another place");

        // Once it got further, a new gap is a new matter.
        flow.sent(10);
        flow.confirmed(10);
        flow.refused(11);
        assert!(flow.has_room());
        flow.sent(20);
        flow.confirmed(20);
        flow.refused(11);
        assert!(flow.has_room());
    }

    #[test]
    fn a_follower_further_on_than_what_was_sent_moves_it_forward() {
        let mut flow = ReplicationFlow::default();
        assert_eq!(
            flow.first_to_send(40),
            40,
            "next_index wins when it is ahead"
        );
        flow.confirmed(50);
        assert_eq!(flow.first_to_send(51), 51);
        flow.sent(50); // nothing new: ignored
        assert_eq!(flow.in_flight(), 0);
    }
}
