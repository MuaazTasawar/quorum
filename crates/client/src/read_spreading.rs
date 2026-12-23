use raft_core::NodeId;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How long a node that could not answer a read is left alone.
const REST: Duration = Duration::from_secs(5);

/// Takes turns between the nodes for reads, leaving out for a while those that did not answer
/// one: a node that is down, or that does not answer reads as a follower, must not cost every
/// few reads a wasted round trip.
pub(crate) struct ReadSpreader {
    /// In order of id.
    nodes: Vec<(NodeId, String)>,
    next: AtomicUsize,
    resting: Mutex<HashMap<NodeId, Instant>>,
}

impl ReadSpreader {
    pub(crate) fn new(nodes: &HashMap<NodeId, String>) -> Self {
        let mut nodes: Vec<_> = nodes.iter().map(|(&id, a)| (id, a.clone())).collect();
        nodes.sort_unstable();
        Self {
            nodes,
            next: AtomicUsize::new(0),
            resting: Mutex::new(HashMap::new()),
        }
    }

    /// The node whose turn it is, or `None` if every node is resting.
    pub(crate) fn pick(&self, now: Instant) -> Option<(NodeId, String)> {
        let mut resting = self.resting.lock().unwrap();
        resting.retain(|_, until| *until > now);
        let awake: Vec<_> = self
            .nodes
            .iter()
            .filter(|(id, _)| !resting.contains_key(id))
            .collect();
        if awake.is_empty() {
            return None;
        }
        let turn = self.next.fetch_add(1, Ordering::Relaxed);
        Some(awake[turn % awake.len()].clone())
    }

    /// This node did not answer a read.
    pub(crate) fn rest(&self, id: NodeId, now: Instant) {
        self.resting.lock().unwrap().insert(id, now + REST);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spreader() -> ReadSpreader {
        ReadSpreader::new(&(1..=3).map(|id| (id, format!("node{id}"))).collect())
    }

    fn turns(spreader: &ReadSpreader, now: Instant, count: usize) -> Vec<NodeId> {
        (0..count)
            .map(|_| spreader.pick(now).expect("a node").0)
            .collect()
    }

    #[test]
    fn the_nodes_take_turns() {
        let now = Instant::now();
        assert_eq!(turns(&spreader(), now, 6), vec![1, 2, 3, 1, 2, 3]);
    }

    #[test]
    fn a_node_that_did_not_answer_is_left_out_for_a_while() {
        let (spreader, now) = (spreader(), Instant::now());
        spreader.rest(2, now);
        assert!(!turns(&spreader, now, 6).contains(&2));
        let almost = now + REST - Duration::from_millis(1);
        assert!(!turns(&spreader, almost, 6).contains(&2));
        assert!(turns(&spreader, now + REST, 3).contains(&2));
    }

    #[test]
    fn with_every_node_resting_there_is_none_to_pick() {
        let (spreader, now) = (spreader(), Instant::now());
        for id in 1..=3 {
            spreader.rest(id, now);
        }
        assert_eq!(spreader.pick(now), None);
        assert!(spreader.pick(now + REST).is_some());
    }
}
