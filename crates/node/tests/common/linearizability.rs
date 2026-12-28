//! A linearizability checker for key-value histories.
//!
//! A history is what clients saw: each operation's invocation, its response (if it got
//! one), and what it returned. The history is linearizable if every operation can be given
//! a single instant between its invocation and its response at which it took effect, such
//! that the results are those of a plain single-copy map executing the operations in that
//! order. That is exactly the promise the cluster makes for writes and for ReadIndex reads.
//!
//! Linearizability is local (Herlihy & Wing): a history is linearizable if and only if the
//! history of each key is. So each key is checked on its own, as a register whose value is
//! "absent" or some bytes. The search is the Wing & Gong algorithm with Lowe's memoisation:
//! at each step only operations whose invocation comes before every pending response may
//! go next, and a (set of operations done, register value) pair that already failed is
//! never explored again.
//!
//! Times are positions in one global order of events recorded by the test (a counter, not
//! a clock), so "A responded before B was invoked" is exact even when simulated time
//! stands still.
//!
//! An operation that never got a definite answer (a timeout, a lost leader, a crash) may
//! or may not have taken effect: its response is treated as "never", which lets the search
//! place it anywhere after its invocation, including after everything else, which is the
//! same as not at all. Reads without an answer tell nothing and should be left out, as
//! should writes the cluster refused before logging them.

use std::collections::{BTreeMap, HashSet};
use std::fmt;

/// What an operation did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Put(String),
    Delete,
    /// A read and the value it returned.
    Get(Option<String>),
    /// Sets the key to `new` if it holds `expected`; `applied` is the answer.
    CompareAndSet {
        expected: Option<String>,
        new: String,
        applied: bool,
    },
}

#[derive(Debug, Clone)]
pub struct Operation {
    pub client: usize,
    pub key: String,
    pub action: Action,
    /// When it was invoked, in the history's event order.
    pub invoked: u64,
    /// When its answer arrived; `None` if it never got a definite one.
    pub returned: Option<u64>,
}

impl fmt::Display for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let end = self
            .returned
            .map_or_else(|| "?".to_string(), |r| r.to_string());
        let action = match &self.action {
            Action::Put(v) => format!("put {v:?}"),
            Action::Delete => "delete".to_string(),
            Action::Get(v) => format!("get -> {v:?}"),
            Action::CompareAndSet {
                expected,
                new,
                applied,
            } => format!("set {new:?} if {expected:?} -> {applied}"),
        };
        write!(
            f,
            "[{:>5}, {:>5}] client {} {} {}",
            self.invoked, end, self.client, self.key, action
        )
    }
}

/// The history of a run, recorded as it happens.
#[derive(Debug, Default)]
pub struct History {
    clock: u64,
    operations: Vec<Operation>,
}

/// An operation that has been invoked and not yet finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pending(usize);

impl History {
    pub fn new() -> Self {
        Self::default()
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Records the invocation of an operation. `action` is provisional for a read: its
    /// result is filled in when it returns.
    pub fn invoke(&mut self, client: usize, key: &str, action: Action) -> Pending {
        let invoked = self.tick();
        self.operations.push(Operation {
            client,
            key: key.to_string(),
            action,
            invoked,
            returned: None,
        });
        Pending(self.operations.len() - 1)
    }

    /// The operation took effect (a write) or returned `value` (a read).
    pub fn ok(&mut self, pending: Pending, read: Option<Option<String>>) {
        let returned = self.tick();
        let op = &mut self.operations[pending.0];
        op.returned = Some(returned);
        if let Some(value) = read {
            op.action = Action::Get(value);
        }
    }

    /// A compare-and-set was answered: made, or refused because the key held something else.
    pub fn decided(&mut self, pending: Pending, made: bool) {
        self.ok(pending, None);
        match &mut self.operations[pending.0].action {
            Action::CompareAndSet { applied, .. } => *applied = made,
            other => assert!(made, "only a compare-and-set can be refused: {other:?}"),
        }
    }

    /// A write that may or may not have taken effect.
    pub fn unknown(&mut self, pending: Pending) {
        self.tick();
        let op = &self.operations[pending.0];
        assert!(
            !matches!(op.action, Action::Get(_)),
            "a read without an answer must be dropped, not left unknown"
        );
    }

    /// An operation that certainly had no effect (refused, or a read without an answer).
    pub fn failed(&mut self, pending: Pending) {
        self.tick();
        self.operations[pending.0].invoked = u64::MAX; // marked for removal
    }

    pub fn operations(&self) -> Vec<Operation> {
        self.operations
            .iter()
            .filter(|op| op.invoked != u64::MAX)
            .cloned()
            .collect()
    }

    /// How many operations ended in each way: (definite, unknown).
    pub fn counts(&self) -> (usize, usize) {
        let ops = self.operations();
        let unknown = ops.iter().filter(|op| op.returned.is_none()).count();
        (ops.len() - unknown, unknown)
    }
}

/// Why a history is not linearizable: the key whose operations cannot be ordered, and those
/// operations, in invocation order.
#[derive(Debug)]
pub struct Violation {
    pub key: String,
    pub operations: Vec<Operation>,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "the history of key {:?} is not linearizable ({} operations, [invoked, returned]):",
            self.key,
            self.operations.len()
        )?;
        for op in &self.operations {
            writeln!(f, "  {op}")?;
        }
        Ok(())
    }
}

/// Checks a whole history, key by key.
pub fn check(operations: &[Operation]) -> Result<(), Violation> {
    let mut by_key: BTreeMap<&str, Vec<Operation>> = BTreeMap::new();
    for op in operations {
        by_key.entry(op.key.as_str()).or_default().push(op.clone());
    }
    for (key, mut ops) in by_key {
        ops.sort_by_key(|op| op.invoked);
        if !register_is_linearizable(&ops) {
            return Err(Violation {
                key: key.to_string(),
                operations: ops,
            });
        }
    }
    Ok(())
}

/// A set of operation indexes.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Done(Vec<u64>);

impl Done {
    fn new(n: usize) -> Self {
        Done(vec![0; n.div_ceil(64)])
    }
    fn has(&self, i: usize) -> bool {
        self.0[i / 64] & (1 << (i % 64)) != 0
    }
    fn set(&mut self, i: usize) {
        self.0[i / 64] |= 1 << (i % 64);
    }
    fn clear(&mut self, i: usize) {
        self.0[i / 64] &= !(1 << (i % 64));
    }
}

/// What applying `op` to a register holding `value` gives, or `None` if `op` cannot go
/// next (a read that would have returned something else, a compare-and-set that would have been
/// answered otherwise). One without an answer goes either way, whatever the key holds.
fn step(value: &Option<String>, op: &Operation) -> Option<Option<String>> {
    match &op.action {
        Action::Put(v) => Some(Some(v.clone())),
        Action::Delete => Some(None),
        Action::Get(seen) => (seen == value).then(|| value.clone()),
        Action::CompareAndSet {
            expected,
            new,
            applied,
        } => {
            let holds = expected == value;
            if op.returned.is_some() && holds != *applied {
                return None;
            }
            Some(if holds {
                Some(new.clone())
            } else {
                value.clone()
            })
        }
    }
}

fn register_is_linearizable(ops: &[Operation]) -> bool {
    let n = ops.len();
    let mut done = Done::new(n);
    let mut failed: HashSet<(Done, Option<String>)> = HashSet::new();
    // An explicit stack instead of recursion: histories can be long.
    // Each frame: the register value before it, and the next candidate to try.
    let mut stack: Vec<(Option<String>, usize, Option<usize>)> = vec![(None, 0, None)];
    let mut remaining = n;
    loop {
        if remaining == 0 {
            return true;
        }
        let Some((value, next, _)) = stack.last().cloned() else {
            return false;
        };
        // Only an operation invoked before every pending response can go next.
        let deadline = (0..n)
            .filter(|&i| !done.has(i))
            .filter_map(|i| ops[i].returned)
            .min()
            .unwrap_or(u64::MAX);
        let candidate = (next..n).find(|&i| !done.has(i) && ops[i].invoked < deadline);
        match candidate {
            Some(i) => {
                stack.last_mut().unwrap().1 = i + 1;
                if let Some(after) = step(&value, &ops[i]) {
                    done.set(i);
                    if failed.contains(&(done.clone(), after.clone())) {
                        done.clear(i);
                        continue;
                    }
                    remaining -= 1;
                    stack.push((after, 0, Some(i)));
                }
            }
            None => {
                // Nothing can go next from here: this state is a dead end.
                let (value, _, taken) = stack.pop().unwrap();
                let Some(i) = taken else {
                    return false;
                };
                failed.insert((done.clone(), value));
                done.clear(i);
                remaining += 1;
            }
        }
    }
}
