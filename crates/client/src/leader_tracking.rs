use raft_core::NodeId;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How long a node that did not answer is tried after all the others.
const REST: Duration = Duration::from_secs(5);

/// Tracks which node the client currently believes is the leader, and falls
/// back to round-robin probing the rest of the cluster when that guess is
/// wrong or unknown. A `std::sync::Mutex` is fine here (not `tokio::sync`) -
/// callers only ever hold it for a plain read/write of a small Copy value,
/// never across an `.await`.
pub struct LeaderTracker {
    /// node_id -> metrics API address (e.g. "127.0.0.1:8000")
    nodes: HashMap<NodeId, String>,
    current_guess: Mutex<Option<NodeId>>,
    /// The nodes that did not answer lately, and when.
    silent: Mutex<HashMap<NodeId, Instant>>,
}

impl LeaderTracker {
    pub fn new(nodes: HashMap<NodeId, String>) -> Self {
        Self {
            nodes,
            current_guess: Mutex::new(None),
            silent: Mutex::new(HashMap::new()),
        }
    }

    /// The address to try first: our current best guess at who the leader is,
    /// if we have one.
    pub fn best_guess(&self) -> Option<(NodeId, String)> {
        let guess = *self.current_guess.lock().unwrap();
        guess.and_then(|id| self.nodes.get(&id).map(|addr| (id, addr.clone())))
    }

    /// Every node EXCEPT the one just tried, in a stable order - used when
    /// we have no leader hint at all and must probe the rest of the cluster.
    /// Nodes that did not answer lately come last: finding out again takes seconds.
    pub fn fallback_order(&self, exclude: Option<NodeId>) -> Vec<(NodeId, String)> {
        let mut nodes: Vec<(NodeId, String)> = self
            .nodes
            .iter()
            .filter(|(id, _)| Some(**id) != exclude)
            .map(|(id, addr)| (*id, addr.clone()))
            .collect();
        nodes.sort_by_key(|(id, _)| (self.is_silent(*id), *id)); // deterministic order, easier to reason about in tests/logs
        nodes
    }

    /// Called after a successful request that confirmed which node is leader.
    pub fn record_confirmed_leader(&self, id: NodeId) {
        *self.current_guess.lock().unwrap() = Some(id);
        self.silent.lock().unwrap().remove(&id);
    }

    /// Called when a node gave no answer at all: it is no longer taken for the leader.
    pub fn record_silent(&self, id: NodeId) {
        self.silent.lock().unwrap().insert(id, Instant::now());
        let mut guess = self.current_guess.lock().unwrap();
        if *guess == Some(id) {
            *guess = None;
        }
    }

    fn is_silent(&self, id: NodeId) -> bool {
        let silent = self.silent.lock().unwrap();
        silent.get(&id).is_some_and(|at| at.elapsed() < REST)
    }

    /// Called when a node tells us it isn't the leader, optionally with a hint
    /// about who is. A hint we recognize becomes the new guess; an unrecognized
    /// or absent hint clears the guess so the next call falls back to probing. So does a hint at
    /// a node that just did not answer: the others need a moment to notice that it is gone.
    pub fn record_not_leader(&self, hint: Option<NodeId>) {
        let mut guess = self.current_guess.lock().unwrap();
        *guess = hint.filter(|id| self.nodes.contains_key(id) && !self.is_silent(*id));
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_nodes() -> HashMap<NodeId, String> {
        HashMap::from([
            (1, "127.0.0.1:8001".to_string()),
            (2, "127.0.0.1:8002".to_string()),
            (3, "127.0.0.1:8003".to_string()),
        ])
    }

    #[test]
    fn starts_with_no_guess() {
        let tracker = LeaderTracker::new(sample_nodes());
        assert!(tracker.best_guess().is_none());
    }

    #[test]
    fn records_and_returns_confirmed_leader() {
        let tracker = LeaderTracker::new(sample_nodes());
        tracker.record_confirmed_leader(2);
        assert_eq!(
            tracker.best_guess(),
            Some((2, "127.0.0.1:8002".to_string()))
        );
    }

    #[test]
    fn recognized_hint_becomes_new_guess() {
        let tracker = LeaderTracker::new(sample_nodes());
        tracker.record_not_leader(Some(3));
        assert_eq!(
            tracker.best_guess(),
            Some((3, "127.0.0.1:8003".to_string()))
        );
    }

    #[test]
    fn unrecognized_hint_clears_guess_instead_of_trusting_it() {
        let tracker = LeaderTracker::new(sample_nodes());
        tracker.record_confirmed_leader(1);
        tracker.record_not_leader(Some(99)); // not a real node in this cluster
        assert!(tracker.best_guess().is_none());
    }

    #[test]
    fn a_silent_node_is_no_longer_the_guess_and_comes_last_until_it_answers() {
        let tracker = LeaderTracker::new(sample_nodes());
        let order = || -> Vec<NodeId> {
            let nodes = tracker.fallback_order(None);
            nodes.into_iter().map(|(id, _)| id).collect()
        };
        tracker.record_confirmed_leader(1);
        tracker.record_silent(1);
        assert!(tracker.best_guess().is_none());
        assert_eq!(order(), vec![2, 3, 1]);
        tracker.record_not_leader(Some(1));
        assert!(tracker.best_guess().is_none(), "an outdated hint");
        tracker.record_confirmed_leader(1);
        assert_eq!(order(), vec![1, 2, 3]);
        tracker.record_not_leader(Some(1));
        assert!(tracker.best_guess().is_some());
    }

    #[test]
    fn fallback_order_excludes_the_given_node() {
        let tracker = LeaderTracker::new(sample_nodes());
        let fallback = tracker.fallback_order(Some(1));
        let ids: Vec<NodeId> = fallback.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, vec![2, 3]);
    }
}
